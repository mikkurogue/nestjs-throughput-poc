# Memory profile: end-to-end streamed upload to Azure Blob Storage, NestJS

How much memory the NestJS upload endpoint (`POST /api/upload/:contractId`) needs while
receiving a file and forwarding it, block by block, into Azure Blob Storage (Azurite locally) —
and whether it stays flat regardless of file size. Port of the Rust upload doc.

## The streaming path

Nest's default body parsers and `FileInterceptor` (multer) are out: multer either buffers the
file in memory or writes it to a temp file, which breaks both constraints (no materializing in
memory, read-only filesystem). So:

- `NestFactory.create(AppModule, { bodyParser: false })`, then only a JSON parser registered
  (limited to the 4 MiB job cap) — multipart requests reach the handler untouched.
- `UploadController.store` (`src/http/upload.controller.ts`) pipes the raw Express request into
  **busboy**, which emits the `file` part as a `Readable` (256 KiB `fileHwm`).
- That stream goes to `Blobs.upload` (`src/services/blob.ts`), which hands it to the SDK's
  `BlockBlobClient.uploadStream(stream, 256 KiB, 2)`. The SDK's `BufferScheduler` fills
  256 KiB buffers, stages each as a block (`PutBlock`) and commits the block list
  (`PutBlockList`) at the end. With `maxConcurrency = 2` it allocates **two** buffers and runs
  **two** PutBlocks at once; when both are busy it pauses the source, so busboy stops reading
  the socket and the client's upload slows down.
- **Abandoned uploads are recorded.** A client disconnect destroys busboy's file stream with an
  error, `uploadStream` rejects without committing, and `Blobs.upload` logs
  `upload abandoned before the blob was committed path=… received=… error=…` — e.g. a 512 MiB
  upload killed after 3 s logs `received=82706275 error=client disconnected mid-upload`. Uncommitted
  blocks are garbage-collected by the service after seven days; unique blob names
  (`{contract}/{uuid}-{name}`) keep them from colliding with a later upload.

Shared-key auth is built into `@azure/storage-blob` (`StorageSharedKeyCredential`) and works with
Azurite's IP-style URLs out of the box — none of the Rust doc's signing gotchas apply.

Difference from Rust: Rust's stager keeps 2 blocks in flight **plus** one block filling (3
buffers); the SDK's scheduler has 2 buffers total, so it pauses the source one block earlier.

## Configuration

| Variable | Meaning | Local value |
| --- | --- | --- |
| `AZURE_BLOB_ENDPOINT` | Blob service URL, including the account name | `http://127.0.0.1:31991/devstoreaccount1` |
| `AZURE_STORAGE_ACCOUNT` | Storage account | `devstoreaccount1` |
| `AZURE_STORAGE_KEY` | Account key (base64) | Azurite's well-known dev key |
| `AZURE_BLOB_CONTAINER` | Target container (created once per process) | `uploads` |

There is no upload size cap — deliberate for stream ingest, same as the Rust route's
`LimitUploads::none()`. The route requires a detectable file type (`.csv`/`.xlsx` or `?type=`),
so the random-bytes benchmark uploads with `?type=csv`.

## How the numbers were measured

- Node 26.1.0, NestJS 11.2.12 (Express), `@azure/storage-blob` 12.34, busboy 1.6; Apple M3 Pro,
  macOS 26.0.1; Azurite in the `development` k3s namespace (colima VM), via NodePort on loopback.
- Payload: 512 MiB of random bytes (`bench/big.bin`), sent with
  `curl -F "file=@big.bin;type=application/octet-stream"`, three times on one server.
- RSS sampled every 100 ms externally (`ps -o rss=`), plus idle samples before/after.
- Integrity: the last uploaded blob was read back through the range reader and its SHA-256
  compared with the source file — **match**.

## Results

| Phase | RSS |
| --- | --- |
| Startup / idle (5 s) | 58 MiB |
| Warm idle baseline (30 s after start) | 58.6 MiB (60,032 KiB) |
| After 1st / 2nd / 3rd 512 MiB upload | 116.9 / 112.5 / 98.4 MiB (no growth) |
| **Peak during uploads** | **138.7 MiB** (142,000 KiB) |
| After ~70 s idle | 57.1 MiB (58,464 KiB) — back to baseline |

| Upload | Throughput |
| --- | --- |
| 512 MiB #1 / #2 / #3 | 27.7 / 23.2 / 18.3 MiB/s |
| 142 MB csv (ingest doc, fresh server) | 34.0 MiB/s, peak 157.8 MiB |
| SDK `uploadStream` from a local file, no HTTP server (ceiling) | 23.8 / 31.5 MiB/s |

## Findings

- **Memory does not scale with file size.** A 512 MiB upload peaks ~80 MiB above the warm
  baseline (139 vs 59 MiB), three consecutive uploads don't grow it, and 70 s later the process
  is back to its baseline.
- **The peak is V8 heap, not buffering.** Live upload buffers are 2 × 256 KiB plus busboy's
  256 KiB; the rest is per-request garbage (Buffers from the socket, the SDK's request objects)
  that the young generation collects in bulk — so RSS breathes between ~100 and ~140 MiB under
  load instead of holding a fixed plateau.
- **Throughput is Azurite-bound on this setup.** The endpoint (18–28 MiB/s) runs in the same band
  as the bare SDK with no HTTP server at all (24–32 MiB/s); during the run the Azurite pod sat at
  ~1 core (it's single-threaded Node too) and its memory climbed to 1.7 GiB of in-memory block
  metadata, which is also why each consecutive upload got slower. Restarting Azurite resets it.
  Nest + busboy add no measurable overhead on top of the SDK.
- **Back-pressure behaves as designed.** Two PutBlocks outstanding at most; when both are busy
  the scheduler pauses busboy, busboy stops reading the request, TCP flow control slows the
  client.

## Caveats and limits

- **12.5 GiB ceiling per blob at 256 KiB blocks** (50,000 blocks per blob), same as Rust.
- **Local Azurite throughput is not production throughput.** Azurite degrades as it accumulates
  blocks; real Azure Blob will have higher per-request latency and favor larger blocks.
- **Validation is manual**, as in Rust: `file` must be present (422), the type must be
  detectable (422), a malformed multipart body is a 400.
- **Only one container**, ensured once per process (`createIfNotExists`, cached).

## Where the allocations are

Per 512 MiB upload at 256 KiB blocks (2,048 blocks):

| Allocation | Count | Notes |
| --- | --- | --- |
| Socket read Buffers (busboy input) | ~8,000+ | 64 KiB socket reads, short-lived |
| busboy part chunks | per socket read | slices of the input, no copy |
| SDK block buffers | 2 (pooled by `BufferScheduler`) | reused across blocks |
| SDK request objects / headers per PutBlock | 2,048 | pipeline policies, signing, response parsing |

Unlike Rust's per-block `BytesMut`, the SDK already pools its block buffers — the steady-state
churn is the per-request objects and socket Buffers, which is what drives the young generation.
The Rust doc's "two-slot ring" is effectively what `BufferScheduler` does.

## Reproducing

```sh
npm run build && npm start &          # .env → Azurite + Postgres in k8s `development`
PID=$(pgrep -f dist/src/main.js | head -1)
node dist/scripts/fixtures.js bench   # bench/big.bin = 512 MiB random
curl -F "file=@bench/big.bin;type=application/octet-stream" \
  "http://127.0.0.1:8000/api/upload/contract-42?type=csv"

UPLOAD_ONLY=1 scripts/bench.sh        # the whole phase: warm idle, 3 uploads, peak, sha, idle decay
node --env-file=.env dist/scripts/ceiling.js sha <blob path>   # integrity
```

Abandonment check: `timeout 3 curl -F "file=@bench/big.bin" ".../api/upload/contract-42?type=csv"`
and look for `upload abandoned before the blob was committed` in the server log.
