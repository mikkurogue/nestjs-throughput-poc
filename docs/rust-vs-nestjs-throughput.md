# Rust (laravel-rs) vs NestJS: raw throughput and memory for the streaming ingest

Both implementations do the same work with the same I/O shape: multipart upload streamed into
Azure Blob in 256 KiB blocks (2 in flight), blob read back as 256 KiB range GETs, xlsx converted to
csv with a tee into a second blob, csv parsed, mapped and streamed into `COPY chuds (...) FROM
STDIN` in one transaction. Same routes, same job payload, same schema, same row counts.

- Rust numbers: [`laravel-rs-throughput-poc/docs`](../../laravel-rs-throughput-poc/docs) (release
  build, mimalloc).
- NestJS numbers: [ingest](memory-on-end2end-streaming-ingest-copy.md) and
  [upload](memory-on-end2end-streaming-upload-to-azure-store.md) docs in this repo.

## Read this first: the two runs were not on the same machine

The Rust numbers were taken on Linux with Postgres in a k3s cluster over the LAN and Azurite on
loopback. The NestJS numbers were taken on an Apple M3 Pro (macOS) with Postgres and Azurite in a
colima k3s VM. The Rust app was **not** re-run on the NestJS setup.

To keep the comparison honest, the NestJS setup's **infrastructure ceilings** were measured with no
framework and no parsing:

| Ceiling on the NestJS setup | Result |
| --- | --- |
| Pre-encoded rows straight into COPY | 645k–712k rows/s |
| 256 KiB range GETs from Azurite | 42 MiB/s |

The Rust pipeline reached **769k–804k rows/s** on its own setup — *above* the raw COPY ceiling of
the NestJS setup. So the throughput gap below is partly infrastructure. The most comparable
figures are therefore:

1. **Memory shape**: flat or growing, floor, peak above baseline. These are largely independent of
   the infrastructure.
2. **Each implementation relative to what it can reach**: Rust at or above the database's
   ingestion rate; Node's CPU ceiling vs the COPY ceiling.
3. **CPU-bound paths** (xlsx), where infrastructure matters least.

For an exact head-to-head, run both apps against `k8s/development.yaml` on one machine (see
[Running both on the same infrastructure](#running-both-on-the-same-infrastructure)).

## Ingest (3.5M-row csv, 300k-row xlsx)

| Phase | Rust | NestJS | Notes |
| --- | --- | --- | --- |
| Idle after startup | 46.7 MiB | 57.9 MiB | +11 MiB |
| Ingest csv: peak RSS | 136.4 MiB | 180.5 MiB | 1.3× |
| Ingest csv again (same process): peak | 143.0 MiB | 162.5 MiB | both plateau, no slope |
| Ingest 100 KiB csv: peak | 67.0 MiB | 140.2 MiB | 2.1×: Node's fixed warm-process cost |
| Ingest csv: throughput, like-for-like range reader | **769k–804k rows/s** | **207k–401k rows/s** | ~2–3.5×, partly infrastructure (see above) |
| Ingest csv: throughput, Node with one streaming GET | — | 466k–607k rows/s | same memory (176 MiB) |
| Node CPU per row (csv) | — | ~1.5 µs (5.0–5.9 s / 3.5M) | ≈ 650–700k rows/s per process max |
| xlsx end-to-end: peak RSS | **98.9 MiB** | **366.7 MiB** | 3.7× |
| xlsx end-to-end: throughput | **~557k rows/s** | **137k rows/s** | 4×, CPU-bound in Node (exceljs) |
| Allocator/heap knob | `MIMALLOC_PURGE_DELAY=0`: 116 MiB, same speed | `--max-semi-space-size=64`: 218 MiB, slightly slower | Rust's knob helps; Node's doesn't here |
| ~1 min idle after big ingests | 108.6 MiB, still decaying | 58.3 MiB, back to baseline | V8 returns memory faster |
| 4 concurrent csv ingests, one process | not measured | 260k–320k rows/s aggregate, 215 MiB | no gain over 1; infrastructure-bound |

## Upload (512 MiB random bytes, 3× on one server)

| | Rust | NestJS |
| --- | --- | --- |
| Warm idle | 44 MiB | 58.6 MiB |
| Peak during uploads | **91 MiB** | **138.7 MiB** |
| After each upload | 67 / 58 / 63 MiB | 116.9 / 112.5 / 98.4 MiB |
| After ~70 s idle | 62 MiB | 57.1 MiB |
| Throughput | ~43 MiB/s (Azurite on loopback) | 18–28 MiB/s (Azurite in the VM; SDK alone: 24–32) |
| Integrity (sha256 round-trip) | match | match |

## Findings

- **Both designs hold.** Every stage is bounded in both implementations. Neither grows with file
  size, repeated runs, or (Node) concurrent runs, and back-pressure reaches the client in both.
  The Node port needed no unbounded buffer anywhere: `stream.pipeline` with small
  `highWaterMark`s does the job of Rust's bounded channels.
- **Memory: Node costs a fixed ~50–80 MiB more under load, and much more on xlsx.** On csv the gap
  is the price of a warm V8 process (heap headroom, JIT, SDKs), not buffering: a 100 KiB file
  costs Node 140 MiB, a 142 MB file 162–181 MiB. On xlsx the gap is the library: exceljs
  materializes row and cell objects, and peaks at 3.7× Rust's `libxcsv`.
- **Throughput: Rust is ahead, by more than this infrastructure can show on csv and clearly on
  xlsx.** Rust's csv ingest saturated its database (769k–804k rows/s). Node's like-for-like
  pipeline (range GETs) did 207k–401k rows/s here without saturating CPU, because ~540 sequential
  SDK range requests interleave with parsing on one JS thread. With one streaming GET it reaches
  466k–607k rows/s and becomes CPU-bound at ~1.5 µs/row. That puts a **Node process's ceiling at
  roughly 650–700k rows/s, close to Rust's measured rate**, but with all of Node's headroom used
  up where Rust still had threads to spare. On xlsx, which is CPU-bound in both, Rust is **4×**
  faster at about a quarter of the memory.
- **Scaling differs.** Rust spreads parse and COPY across threads within one process. A Node
  process has one JS thread, so beyond ~700k rows/s Node scales by adding processes or pods.
  Within one process, extra concurrent ingests share that thread.
- **Node recovers idle memory faster.** 70 s after load Node is back at its startup baseline
  (57–58 MiB). Rust/mimalloc was still decaying from 109 MiB after ~1 min (upload: 62 MiB). Rust's
  `MIMALLOC_PURGE_DELAY=0` closes that gap.
- **Upload is a wash on this setup.** Both stream with 2 blocks in flight and are bound by Azurite,
  not the app. The NestJS endpoint runs at the speed of the bare SDK.

## What it means

| If you care about… | Then |
| --- | --- |
| Per-pod memory for csv ingest | Rust ~140 MiB vs Node ~180 MiB peak. Both flat; Node needs roughly 1.3× the pod limit. |
| xlsx ingest | Rust wins clearly: 4× throughput at ~¼ the memory. In Node, avoid exceljs on hot paths. |
| Raw csv rows/s per process | Rust saturates the database with CPU to spare. Node can reach ~650–700k rows/s on one core with the streaming reader, a similar range on this hardware, with no headroom left. |
| Many concurrent ingests | Rust uses more cores in one process. Node needs more processes or pods. |
| Idle footprint | Comparable (44–47 vs 58 MiB), and Node returns to it faster. |

## Running both on the same infrastructure

Both apps speak to the same schema (`database/schema.sql` is the laravel-rs migrations compiled
for Postgres), so the Rust app can be pointed at the `development` namespace as-is:

```sh
kubectl --context colima-k3s apply -f k8s/development.yaml

# Rust (in ../laravel-rs-throughput-poc), .env:
#   DATABASE_URL=postgres://postgres:password@127.0.0.1:31532/laravel
#   AZURE_BLOB_ENDPOINT=http://127.0.0.1:31991/devstoreaccount1
cargo build --release && target/release/laravel-rs

# NestJS (this repo)
npm run build && npm start
```

Then run the same payloads (`node dist/scripts/fixtures.js bench`) through both and sample RSS
the same way (`ps -o rss=` every 100 ms). On macOS, Rust's `peak_rss_kib` (Linux `VmHWM`) is
absent, so use external sampling there too. Restart Azurite between upload-heavy runs. It slows
down as its in-memory block metadata grows.
