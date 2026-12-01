#!/usr/bin/env bash
# Run the 4 x 5 row-size/concurrency matrix for big-row writes and indexed
# c_varchar updates. The update-index run follows its write run so the selected
# c_pad size cohort exists, while the update-index Lua itself never writes c_pad.
set -uo pipefail

sysbench=${SYSBENCH:-/data/sysbench/src/sysbench}
monitor=${MONITOR:-/data/sysbench/percona/monitor.sh}
write_lua=${WRITE_LUA:-/data/sysbench/src/lua/raft_bigrow_write.lua}
index_lua=${INDEX_LUA:-/data/sysbench/src/lua/raft_bigrow_update_index.lua}
mysql_host=${MYSQL_HOST:-10.188.62.79}
mysql_port=${MYSQL_PORT:-6608}
mysql_user=${MYSQL_USER:-root}
mysql_password=${MYSQL_PASSWORD:-root}
mysql_db=${MYSQL_DB:-test}
schema_db=${SCHEMA_DB:-test}
table_prefix=${TABLE_PREFIX:-sbtest}
table_count=${TABLES:-128}
table_size=${TABLE_SIZE:-10000}
duration=${DURATION:-180}
report_interval=${REPORT_INTERVAL:-1}
out_base=${1:-/tmp/percona-raft-bigrow-matrix-$(date +%Y%m%d-%H%M%S)}

members=(
  10.188.62.79:6608
  10.214.38.209:6608
  10.214.39.213:6608
)
read -r -a row_lengths <<< "${ROW_LENGTHS:-65536 131072 524288 1048576}"
read -r -a threads_list <<< "${THREADS_LIST:-8 16 32 64 128}"

for required in "$sysbench" "$monitor" "$write_lua" "$index_lua"; do
  [[ -e "$required" ]] || { echo "missing required path: $required" >&2; exit 66; }
done
[[ "$mysql_port" == "6608" ]] || { echo "refusing port $mysql_port; expected MySQL 8 port 6608" >&2; exit 64; }
mkdir -p "$out_base"
status_file="$out_base/matrix-status.tsv"
printf 'scenario\trow_length_bytes\tthreads\trc\tstart_utc\tend_utc\tout_dir\n' > "$status_file"

run_case() {
  local workload=$1 row_length=$2 threads=$3 tag out rc start end
  tag="${workload}_row${row_length}_threads${threads}"
  out="$out_base/$tag"
  start=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  printf 'START %s row_length=%s threads=%s at %s\n' "$workload" "$row_length" "$threads" "$start"

  local -a load=("$sysbench")
  if [[ "$workload" == "write" ]]; then
    load+=("$write_lua")
  else
    load+=("$index_lua")
  fi
  load+=(
    --target=raft
    --mysql-host="$mysql_host"
    --mysql-port="$mysql_port"
    --mysql-user="$mysql_user"
    --mysql-password="$mysql_password"
    --mysql-db="$mysql_db"
    --schema-db="$schema_db"
    --table-prefix="$table_prefix"
    --tables="$table_count"
    --table-size="$table_size"
    --row-length="$row_length"
    --threads="$threads"
    --time="$duration"
    --report-interval="$report_interval"
    --percentile=99
  )

  load+=(run)

  bash "$monitor" \
    --sysbench="$sysbench" \
    --member "${members[0]}" \
    --member "${members[1]}" \
    --member "${members[2]}" \
    --user="$mysql_user" \
    --password="$mysql_password" \
    --interval-ms=500 \
    --ring-interval-ms=250 \
    --host-metrics \
    --node-exporter-port=9100 \
    --post-failure-seconds=30 \
    --out-dir="$out" \
    --tag="$tag" \
    --print-full \
    -- "${load[@]}"
  rc=$?

  end=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$workload" "$row_length" "$threads" "$rc" "$start" "$end" "$out" >> "$status_file"
  printf 'DONE %s rc=%s at %s out=%s\n' "$tag" "$rc" "$end" "$out"
  return "$rc"
}

for row_length in "${row_lengths[@]}"; do
  for threads in "${threads_list[@]}"; do
    run_case write "$row_length" "$threads" || exit $?
    run_case update_index "$row_length" "$threads" || exit $?
  done
done

echo "bigrow_matrix=PASS output=$out_base"
