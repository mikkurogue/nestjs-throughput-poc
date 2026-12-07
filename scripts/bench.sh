#!/usr/bin/env bash
# Phase-by-phase memory + throughput benchmark, mirroring the Rust docs' methodology:
# server restarted between phases, RSS sampled externally every 100 ms (`ps -o rss=`),
# rows counted in `chuds` after every ingest.
#
#   npm run build && node dist/scripts/fixtures.js bench && scripts/bench.sh
#   UPLOAD_ONLY=1 scripts/bench.sh     # only the 3 × 512 MiB upload phase (appends)
#
# Results: one JSON object per phase in bench/results.ndjson.
set -euo pipefail
cd "$(dirname "$0")/.."

BASE=http://127.0.0.1:${PORT:-8000}
OUT=bench/results.ndjson
K="kubectl --context colima-k3s -n development"
PID=""
[ "${UPLOAD_ONLY:-}" = 1 ] || : > "$OUT"

psql() { $K exec deploy/postgres -- psql -U postgres -d laravel -tAc "$1"; }
truncate_chuds() { psql 'TRUNCATE chuds RESTART IDENTITY' > /dev/null; }
count_chuds() { psql 'SELECT count(*) FROM chuds'; }

start() {
  node --env-file=.env ${NODE_FLAGS:-} dist/src/main.js > bench/server.log 2>&1 &
  PID=$!
  until curl -sf "$BASE/up" > /dev/null; do sleep 0.1; done
}
stop() { kill "$PID"; wait "$PID" 2> /dev/null || true; PID=""; }
rss() { ps -o rss= -p "$PID" | tr -d ' '; }
cpu_s() { ps -o time= -p "$PID" | awk -F: '{ if (NF == 3) print $1*3600 + $2*60 + $3; else print $1*60 + $2 }'; }
now() { node -e 'console.log(performance.timeOrigin + performance.now())'; }

sample_start() {
  touch bench/.sampling
  (
    max=0
    while [ -f bench/.sampling ]; do
      r=$(ps -o rss= -p "$PID" | tr -d ' ') || break
      [ "${r:-0}" -gt "$max" ] && max=$r
      sleep 0.1
    done
    echo "$max" > bench/.peak
  ) &
  SAMPLER=$!
}
sample_stop() { rm -f bench/.sampling; wait "$SAMPLER"; peak=$(cat bench/.peak); }

upload() { curl -sf -F "file=@$1;type=$2" "$BASE/api/upload/contract-42${3:-}"; }

job='{"tenantId":"t","fileUploadId":"u","fileId":"f","targetTable":"chuds","entityTargetColumns":["name"],"columns":[{"source":"name","target":"name"}]}'

ingest() {
  local id
  id=$(curl -sf -X POST -H 'content-type: application/json' -d "{\"blob\":\"$1\",\"job\":$job}" "$BASE/api/ingest" | jq -r .ingest_id)
  while :; do
    status=$(curl -sf "$BASE/api/ingest/$id")
    case $(jq -r .status <<< "$status") in completed | failed) break ;; esac
    sleep 0.1
  done
  jq -c '{status, rows, bytes_read, duration_ms, error}' <<< "$status"
}

record() { echo "$1" | tee -a "$OUT"; }

if [ "${UPLOAD_ONLY:-}" != 1 ]; then
echo "== ceilings (no framework, no parsing)"
truncate_chuds
record "$(node --env-file=.env dist/scripts/ceiling.js copy bench/names.txt)"
truncate_chuds

echo "== 1. startup / idle + 2. upload 142 MB csv"
start
sleep 5
idle=$(rss)
sample_start
t0=$(now)
big_csv=$(upload bench/big.csv text/csv | jq -r .blob)
t1=$(now)
sample_stop
record "$(jq -nc --argjson idle "$idle" --argjson peak "$peak" --argjson ms "$(bc <<< "$t1 - $t0")" --argjson bytes "$(stat -f %z bench/big.csv)" \
  '{phase: "startup idle (5 s)", rss_kib: $idle}, {phase: "upload big.csv", peak_rss_kib: $peak, ms: $ms, mib_per_s: ($bytes / 1048576 / ($ms / 1000))}')"
stop
record "$(node --env-file=.env dist/scripts/ceiling.js read "$big_csv")"

echo "== 3. ingest big.csv, 4. again on the same server, 7. idle after"
start
truncate_chuds
for phase in "ingest big.csv" "ingest big.csv again (same server)"; do
  c0=$(cpu_s)
  sample_start
  result=$(ingest "$big_csv")
  sample_stop
  c1=$(cpu_s)
  record "$(jq -c --arg phase "$phase" --argjson peak "$peak" --argjson cpu "$(bc <<< "$c1 - $c0")" --argjson rss "$(rss)" \
    '{phase: $phase, peak_rss_kib: $peak, rss_after_kib: $rss, cpu_s: $cpu, rows_per_s: (.rows / (.duration_ms / 1000) | floor)} + .' <<< "$result")"
done
record "$(jq -nc --argjson n "$(count_chuds)" '{integrity: "chuds after 2 × big.csv", rows: $n, expected: 7000000}')"
sleep 60
record "$(jq -nc --argjson rss "$(rss)" '{phase: "~60 s idle after big ingests", rss_kib: $rss}')"
stop
truncate_chuds

echo "== 5. ingest small.csv"
start
small_csv=$(upload bench/small.csv text/csv | jq -r .blob)
sample_start
result=$(ingest "$small_csv")
sample_stop
record "$(jq -c --argjson peak "$peak" '{phase: "ingest small.csv", peak_rss_kib: $peak} + .' <<< "$result")"
stop

echo "== 6. xlsx end-to-end (upload + convert + tee + COPY)"
start
sample_start
xlsx=$(upload bench/big.xlsx application/vnd.openxmlformats-officedocument.spreadsheetml.sheet | jq -r .blob)
c0=$(cpu_s)
result=$(ingest "$xlsx")
c1=$(cpu_s)
sample_stop
record "$(jq -c --argjson peak "$peak" --argjson cpu "$(bc <<< "$c1 - $c0")" \
  '{phase: "xlsx end-to-end", peak_rss_kib: $peak, cpu_s: $cpu, rows_per_s: (.rows / (.duration_ms / 1000) | floor)} + .' <<< "$result")"
stop
record "$(jq -nc --argjson n "$(count_chuds)" '{integrity: "chuds after small.csv + big.xlsx", rows: $n, expected: 302395}')"
truncate_chuds

echo "== 8. ingest big.csv with --max-semi-space-size=64 (young-gen knob)"
NODE_FLAGS=--max-semi-space-size=64 start
sample_start
result=$(ingest "$big_csv")
sample_stop
record "$(jq -c --argjson peak "$peak" '{phase: "ingest big.csv, --max-semi-space-size=64", peak_rss_kib: $peak, rows_per_s: (.rows / (.duration_ms / 1000) | floor)} + .' <<< "$result")"
stop
truncate_chuds

echo "== 9. 4 concurrent big.csv ingests on one process"
start
sample_start
t0=$(now)
pids=()
for i in 1 2 3 4; do
  ingest "$big_csv" > "bench/.concurrent.$i" &
  pids+=($!)
done
wait "${pids[@]}"
t1=$(now)
sample_stop
rows=$(count_chuds)
record "$(jq -nc --argjson peak "$peak" --argjson ms "$(bc <<< "$t1 - $t0")" --argjson rows "$rows" \
  '{phase: "4 concurrent big.csv ingests", peak_rss_kib: $peak, wall_ms: $ms, rows: $rows, expected: 14000000, aggregate_rows_per_s: ($rows / ($ms / 1000) | floor)}')"
cat bench/.concurrent.* | tee -a "$OUT"
stop
truncate_chuds

fi

echo "== 10. upload doc: 3 × 512 MiB random uploads on one server"
start
sleep 30
record "$(jq -nc --argjson rss "$(rss)" '{phase: "upload: warm idle (30 s)", rss_kib: $rss}')"
sample_start
for i in 1 2 3; do
  t0=$(now)
  # Opaque bytes: the route requires a file type, so pass one explicitly.
  blob=$(upload bench/big.bin application/octet-stream "?type=csv" | jq -r .blob)
  t1=$(now)
  record "$(jq -nc --arg i "$i" --argjson rss "$(rss)" --argjson ms "$(bc <<< "$t1 - $t0")" \
    '{phase: ("upload 512 MiB #" + $i), rss_after_kib: $rss, ms: $ms, mib_per_s: (512 / ($ms / 1000))}')"
done
sample_stop
record "$(jq -nc --argjson peak "$peak" '{phase: "upload: peak during 3 × 512 MiB", peak_rss_kib: $peak}')"
record "$(jq -nc --arg ok "$([ "$(node --env-file=.env dist/scripts/ceiling.js sha "$blob")" = "$(shasum -a 256 bench/big.bin | cut -d' ' -f1)" ] && echo match || echo MISMATCH)" '{integrity: "sha256 of last 512 MiB blob", result: $ok}')"
sleep 70
record "$(jq -nc --argjson rss "$(rss)" '{phase: "upload: ~70 s idle after", rss_kib: $rss}')"
stop

echo "done → $OUT"
