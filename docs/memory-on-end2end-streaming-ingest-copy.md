# Memory & throughput profile: end-to-end streaming ingest (azure → csv/xlsx → COPY), NestJS

The NestJS port of the full ingest path from `laravel-rs-throughput-poc`: a multipart upload
streams into blob storage, then a background worker streams the blob back — converting xlsx to
CSV on the way through `exceljs` — parses it with `csv-parse`, maps columns against a job
payload, and `COPY FROM STDIN`s the rows into PostgreSQL, without holding a whole file, worksheet
or result set in memory. This doc measures what that costs in Node.js, and why.

Companion to [the upload doc](memory-on-end2end-streaming-upload-to-azure-store.md); the
side-by-side with the Rust numbers is in [rust-vs-nestjs-throughput.md](rust-vs-nestjs-throughput.md).

## The pipeline

```
upload:   multipart (busboy) ──256 KiB blocks, 2 in flight──▶ azure (raw file)

ingest:   azure range-GETs (256 KiB, highWaterMark 1 = one range ahead)
            │
            ├─ csv ───────────────────────────────────────────┐
            │                                                 │
            └─ xlsx ─▶ exceljs WorkbookReader (sequential) ──┤  tee: `pipe` to two destinations,
                       → csv lines, 256 KiB chunks            │  waits for both to drain
                       tee: stage chunk to azure AND feed     ▼
                                                          csv-parse (Transform, 64 records hwm)
                                                              │
                                                              ▼
                                                          CopyEncoder: header → mapping,
                                                          rows → COPY text, 256 KiB flushes
                                                              │
                                                              ▼
                                                          COPY chuds (...) FROM STDIN
                                                          (pg-copy-streams; one transaction)
```

Same shape as the Rust pipeline, built from Node streams instead of threads and channels: every
hand-off is a stream with a small `highWaterMark`, and `stream.pipeline` propagates both
back-pressure and errors. One difference in structure: Rust's parser runs on a blocking thread
and the COPY writer on the async runtime; in Node every stage shares **one** JS thread, with
only socket I/O and GC happening off it.

exceljs reads the zip **sequentially**, so the xlsx path needs no seekable reader — it consumes
the same range-GET stream as the csv path. (Rust's `libxcsv` needs `Read + Seek` because it
jumps to the zip central directory first.)

Where the code lives:

| Piece | Location |
| --- | --- |
| CSV parse config (`csv-parse`) | `src/services/csv-reader.ts` |
| Header/column mapping + COPY SQL | `src/services/mapping.ts` |
| Row → COPY text encoding | `src/services/transform.ts` |
| Blob range reader / streaming reader | `src/services/blob.ts` (`Blobs.open`) |
| xlsx → CSV | `src/services/xlsx.ts` |
| Pipeline orchestration + COPY | `src/services/pg-copy.ts` |
| Background worker + pollable status | `src/services/ingest.service.ts` |
| Endpoints | `POST /api/ingest`, `GET /api/ingest/:id` (`src/http/ingest.controller.ts`) |
| End-to-end tests | `test/ingest.test.ts` (Azurite + real Postgres) |

## What bounds memory at every stage

| Stage | Bound |
| --- | --- |
| Upload → azure | 2 × 256 KiB SDK block buffers, 2 PutBlocks in flight (upload doc) |
| Blob read-back | one 256 KiB range buffer + one range read ahead (`highWaterMark: 1`) |
| xlsx conversion → tee | 256 KiB pending csv string + 256 KiB in each tee branch |
| Tee → azure | `uploadStream`: 2 × 256 KiB buffers |
| Parser → encoder | csv-parse readable side: 64 records |
| Encoder → COPY | 256 KiB pending COPY text + one 256 KiB readable buffer |
| Event tail (status polls) | capped at 128 KiB of NDJSON, line-aligned |

Live pipeline buffers are ~1.5–2 MiB, as in Rust. What sits on top is the V8 heap: each record is
a fresh `string[]`, each row a fresh COPY string — garbage the young generation collects every
few milliseconds, so RSS reflects heap sizing rather than buffering.

## How the numbers were measured

- Node 26.1.0, NestJS 11.2.12 on the Express adapter, `tsc` build, `node dist/src/main.js`. No
  flags unless noted (default heap and semi-space sizing).
- Machine: Apple M3 Pro (11 cores, 18 GiB), macOS 26.0.1.
- Postgres 18.7 (`postgres:18-alpine`) and Azurite (`azurite:latest`, blob only) in the
  `development` namespace of a local k3s (colima VM: 6 vCPU, 12 GiB), reached through NodePorts
  that colima forwards to loopback — see `k8s/development.yaml`.
- Payloads (`scripts/fixtures.ts`): `big.csv` — 141,802,519 bytes, 3,500,000 rows, 4 columns;
  `small.csv` — 96,990 bytes, 2,395 rows; `big.xlsx` — 5,980,528 bytes, 300,000 rows, one sheet,
  inline strings. Same row counts as the Rust doc; the csv is 3% smaller (40.5 vs 41.8 bytes/row).
- RSS sampled every 100 ms externally (`ps -o rss=`) while a phase ran; server restarted between
  phases. Node's own `process.resourceUsage().maxRSS` is also reported (`peak_rss_kib` in the
  `completed` event) but it is process-lifetime and includes a **~131 MiB startup spike** (module
  loading, before the first GC shrinks the heap), so it can't isolate a phase — the external
  sampler is the number used below.
- Node CPU time per phase from `ps -o time=`; Postgres CPU from the pod's cgroup `cpu.stat`.
- Integrity: rows counted in `chuds` after each phase and compared to the exact expected count.
- `scripts/bench.sh` runs every phase; `scripts/ceiling.ts` measures the infrastructure alone.

## Infrastructure ceilings (no framework, no parsing)

| Ceiling | Result |
| --- | --- |
| Pre-encoded COPY text → `COPY chuds (name)` (3.5M rows, 49 MB) | **645k–712k rows/s** (2 runs) |
| 256 KiB range GETs of `big.csv`, bytes discarded | **42 MiB/s** (3.2 s for 142 MB) |

These bound what *any* implementation can reach on this setup.

## Results

| Phase | RSS | Throughput |
| --- | --- | --- |
| Startup / idle (5 s) | 59,280 KiB (57.9 MiB) | — |
| Upload 142 MB csv → azure | **161,584 KiB (157.8 MiB)** | 34.0 MiB/s (4.0 s) |
| Ingest csv (142 MB, 3.5M rows) | **184,816 KiB (180.5 MiB)** | **327k rows/s** (10.7 s, 5.65 s CPU) |
| Ingest again on the same server | 166,432 KiB (162.5 MiB — plateau, no slope) | 207k rows/s (16.9 s, 6.81 s CPU) |
| Ingest a 97 KiB csv (2,395 rows) | 143,584 KiB (140.2 MiB) | 50 ms |
| Ingest with `--max-semi-space-size=64` | 222,928 KiB (217.7 MiB) | 305k rows/s |
| xlsx end-to-end (upload + convert + tee + COPY, 300k rows) | **375,456 KiB (366.7 MiB)** | **137k rows/s** (2.2 s, 3.35 s CPU); 8.55 MB csv teed |
| 4 concurrent csv ingests, one process (14M rows) | 219,872 KiB (214.7 MiB) | 260k rows/s aggregate (53.9 s) |
| ~60 s idle after the big ingests | 59,680 KiB (58.3 MiB — back to baseline) | — |

Diagnostic runs (separate server starts, same infra):

| Run | Throughput | Node CPU | Postgres CPU |
| --- | --- | --- | --- |
| 1 csv ingest | ~320k rows/s | 0.53 cores | 0.43 cores |
| 4 concurrent csv ingests | ~320k rows/s aggregate | 0.69 cores | 1.04 cores |
| Range reader, 1 range ahead (default), 2 runs | 401k / 384k rows/s | 5.3 s | — |
| Range reader, 4 ranges ahead, 2 runs | 395k / 326k rows/s | 5.3–5.9 s | — |
| **One streaming GET** (`INGEST_READ_MODE=stream`), 3 runs | **607k / 553k / 466k rows/s** | 5.0–5.3 s | — |
| Streaming GET, peak RSS | 180,208 KiB (176.0 MiB) | — | — |

Integrity: `chuds` held exactly 7,000,000 rows after the two big ingests, 302,395 after
small + xlsx, 14,000,000 after the concurrent run — every parsed row copied, none twice. The
broken-job and empty-file e2e tests assert nothing is committed on failure.

**Variance.** The same single csv ingest measured 207k–401k rows/s across fresh runs with the
range reader. The CPU time per run barely moved (5.3–6.8 s), so the spread is in wait time —
Postgres (WAL/checkpoints after millions of rows) and Azurite behaving differently run to run,
not Node. Read single numbers as ±25%.

## Findings

- **Memory is bounded and flat, but the floor is higher than Rust's.** A 97 KiB file peaks at
  140 MiB and a 142 MB file at 162–181 MiB: the delta between them is ~40 MiB, and it does not
  grow with file size, run count, or concurrency (4 parallel ingests: 215 MiB). Most of the peak
  is the cost of a warm Node process doing *any* work — V8 heap growth, JIT code, the Azure SDK,
  pg and exceljs loaded — not pipeline buffering.
- **Idle recovery is fast.** ~60 s after two 3.5M-row ingests RSS is back to 58 MiB, the startup
  baseline: V8 returns freed pages promptly.
- **The csv ingest is not CPU-bound with the range reader.** One ingest uses 0.53 cores of Node and
  0.43 of Postgres; neither is saturated. The time goes to stage hand-offs: ~540 sequential range
  GETs, each a full SDK request pipeline through Azurite, interleaved with parsing on the one JS
  thread. More read-ahead (4 ranges) does not help; removing the per-range requests does.
- **One streaming GET makes it CPU-bound at ~1.5× the throughput.** With `INGEST_READ_MODE=stream`
  the same ingest runs at 466k–607k rows/s on 5.0–5.3 s of CPU — Node is now ~85% busy on its one
  thread. That puts the **Node pipeline ceiling at ~650–700k rows/s per process** on this machine
  (~1.5 µs of JS per row: parse, map, encode, write), right at the raw COPY ceiling, with no
  memory cost (176 MiB peak).
- **Concurrency in one process doesn't add throughput.** Four parallel ingests ran at 260k–320k
  rows/s *aggregate* with Node at 0.69 cores and Postgres at 1.04 — a shared bottleneck in the
  infrastructure, not the event loop. Past ~700k rows/s the single JS thread *would* become the
  limit; scaling beyond that means more processes (or `worker_threads`), not more async.
- **The xlsx path is expensive in Node.** exceljs's streaming reader builds a row object per row and
  a cell value per cell, plus sax-style XML events: 137k rows/s, CPU-bound (3.35 s CPU in 2.2 s
  wall — GC threads included), peaking at 367 MiB. This is the largest gap to Rust (`libxcsv`:
  557k rows/s at 99 MiB).
- **`--max-semi-space-size` is not a free win here.** The V8 analogue of Rust's allocator knob: a
  64 MiB young generation cut scavenges but raised peak RSS to 218 MiB without improving
  throughput (305k rows/s), because the csv path isn't GC-bound.
- **Back-pressure behaves as designed.** Slow Postgres → the COPY socket's write buffer fills →
  pg-copy-streams stops draining → the encoder's 256 KiB buffer fills → csv-parse pauses → the
  range reader stops fetching. A failed COPY destroys the stream, pg-copy-streams sends
  `CopyFail`, and the transaction rolls back.

## Caveats and limits

- **Different hardware and infrastructure than the Rust doc.** The Rust numbers came from Linux
  against Postgres over LAN with Azurite on loopback; here both run in a colima VM on macOS. The
  raw COPY ceiling here (645–712k rows/s) is *below* what the Rust pipeline reached on its setup
  (769–804k), so absolute rows/s ratios overstate the gap somewhat. See the comparison doc.
- **No `VmHWM` on macOS.** Peaks are external 100 ms samples; a sub-100 ms spike can be missed.
- **The converted csv blob commits before the COPY outcome is known**, same as Rust. If the COPY
  fails, the tee is aborted and the converted blob is not committed.
- **Run status is in-memory** (a `Map` in `IngestService`); a restart loses history and in-flight
  work, same trade-off as Rust's `task::background`.
- **COPY opens before the header is read.** Rust resolves the mapping first, then opens the
  transaction; here the stream needs the COPY destination wired up front. A bad file (e.g. empty)
  still fails before any row is committed — the transaction rolls back — but a connection is
  checked out briefly.
- **exceljs holds the shared-string table in memory** (`sharedStrings: 'cache'`), like libxcsv's
  `InMemorySharedStrings`. The fixture uses inline strings. Workbooks whose sheet XML precedes the
  shared strings in the zip make exceljs buffer more.
- **Strings, not bytes.** csv-parse decodes to UTF-8 strings; invalid UTF-8 is replaced, where the
  Rust parser passes bytes through to Postgres (which rejects them).

## Optimization paths (later)

1. **Stream the blob in one GET for csv** (`INGEST_READ_MODE=stream`, already implemented): ~1.5×
   throughput at the same memory. The range reader stays the default only for a like-for-like
   comparison with Rust's `BlobReader`.
2. **Replace exceljs on the xlsx path.** A sax/zip pipeline that writes csv text straight from
   `<c>` elements without building row/cell objects, or a native converter (`libxcsv` via
   N-API / a sidecar) — the xlsx path is where Node loses most.
3. **Scale out by process, not by async.** One process tops out at ~650–700k rows/s of JS work;
   N pods (or `worker_threads` running separate ingests) is the scaling axis.
4. **Encode bytes, not strings.** csv-parse `raw`/`cast: false` with `Buffer` fields and an
   encoder writing into a reusable `Buffer` would cut per-row string allocation — the
   equivalent of the Rust doc's "zero-copy" items.
5. **Cap the heap for memory-constrained pods** (`--max-old-space-size`, `--max-semi-space-size`
   small): trades GC frequency for RSS; measure per deployment.

## Reproducing

```sh
kubectl --context colima-k3s apply -f k8s/development.yaml
cp .env.example .env && npm install && npm run build && npm run migrate
node dist/scripts/fixtures.js bench          # big.csv, small.csv, big.xlsx, big.bin
scripts/bench.sh                             # every phase → bench/results.ndjson

# by hand
npm start &
curl -F "file=@bench/big.csv;type=text/csv" "http://127.0.0.1:8000/api/upload/contract-42"
curl -s -X POST -H 'Content-Type: application/json' -d '{
  "blob": "<blob path from the upload>",
  "job": {
    "tenantId": "t", "fileUploadId": "u", "fileId": "f",
    "targetTable": "chuds", "entityTargetColumns": ["name"],
    "columns": [{ "source": "name", "target": "name" }]
  }
}' http://127.0.0.1:8000/api/ingest
curl http://127.0.0.1:8000/api/ingest/<ingest_id>     # NDJSON tail + status + stats

# the faster reader
INGEST_READ_MODE=stream npm start
```

The e2e suite covers the whole flow against Azurite and a real Postgres:

```sh
npm test        # csv + xlsx + failure paths, asserts chuds rows
```
