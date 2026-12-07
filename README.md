# nestjs-throughput-poc

A NestJS (Express adapter) port of [`laravel-rs-throughput-poc`](../laravel-rs-throughput-poc), built
to get raw throughput and memory numbers for the same streaming pipeline in Rust and in Node.js.

Same routes, same payloads, same database schema, same I/O pattern:

| Route | What it does |
| --- | --- |
| `POST /api/upload/:contractId[?type=csv\|xlsx]` | Streams the multipart `file` part into Azure Blob Storage, 256 KiB blocks, 2 in flight |
| `POST /api/ingest` | Queues a background ingest of an uploaded blob → `202 { ingest_id }` |
| `GET /api/ingest/:id` | Status, stats and the NDJSON event tail |
| `GET\|POST /api/chuds`, `GET /api/chuds/:id` | The stand-in table's CRUD |
| `GET /api/version`, `GET /up` | Version, health |

The ingest reads the blob back as 256 KiB range GETs, converts xlsx to CSV on the way (teeing the
converted CSV into a `{name}.csv` blob), parses with `csv-parse`, maps the job's columns, and
streams `COPY … FROM STDIN` into Postgres in one transaction.

Dependencies, kept to what the pipeline needs: `@nestjs/*` + `express`, `@azure/storage-blob`
(shared-key auth and `uploadStream` built in), `busboy` (streaming multipart), `csv-parse`,
`exceljs` (streaming xlsx reader), `pg` + `pg-copy-streams`. Tests use `node:test`; no ORM, no
validation library, no Nest CLI.

## Running it

```sh
kubectl --context colima-k3s apply -f k8s/development.yaml   # Postgres :31532, Azurite :31991
cp .env.example .env
npm install && npm run build
npm run migrate        # database/schema.sql — the laravel-rs migrations compiled for Postgres
npm start              # http://127.0.0.1:8000
npm test               # unit + e2e (uses a `laravel_test` database, created on demand)
```

## Benchmarks

```sh
node dist/scripts/fixtures.js bench   # big.csv (3.5M rows), small.csv, big.xlsx (300k), big.bin (512 MiB)
scripts/bench.sh                      # → bench/results.ndjson
```

Findings: [docs/memory-on-end2end-streaming-ingest-copy.md](docs/memory-on-end2end-streaming-ingest-copy.md),
[docs/memory-on-end2end-streaming-upload-to-azure-store.md](docs/memory-on-end2end-streaming-upload-to-azure-store.md)
and the head-to-head [docs/rust-vs-nestjs-throughput.md](docs/rust-vs-nestjs-throughput.md).

## Layout

| Piece | Location |
| --- | --- |
| Bootstrap (no default body parsers; JSON limited to the job cap) | `src/main.ts`, `src/app.module.ts` |
| Upload (busboy → `Blobs.upload`) | `src/http/upload.controller.ts`, `src/services/blob.ts` |
| Ingest endpoints + in-memory run registry | `src/http/ingest.controller.ts`, `src/services/ingest.service.ts` |
| Pipeline orchestration + COPY | `src/services/pg-copy.ts` |
| CSV parse config | `src/services/csv-reader.ts` |
| xlsx → CSV (exceljs streaming) | `src/services/xlsx.ts` |
| Job validation, mapping, COPY encoding, events | `src/services/{job,mapping,transform,events}.ts` |
| Schema | `database/schema.sql` |
| Infra | `k8s/development.yaml` |
