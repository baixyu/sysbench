#!/usr/bin/env bash
# Add the c_varchar secondary index on an existing Raft cluster through the
# supported schema-transition channel. This is setup, not part of the timed run.
set -euo pipefail

mysql_cli=${MYSQL_CLI:-/usr/local/mysql/bin/mysql}
mysql_host=${MYSQL_HOST:-10.188.62.79}
mysql_port=${MYSQL_PORT:-6608}
mysql_user=${MYSQL_USER:-root}
mysql_password=${MYSQL_PASSWORD:-root}
database=${MYSQL_DB:-test}
table_prefix=${TABLE_PREFIX:-sbtest}
tables=${TABLES:-128}
index_name=idx_raft_c_varchar

[[ -x "$mysql_cli" ]] || { echo "mysql client not executable: $mysql_cli" >&2; exit 66; }
[[ "$mysql_port" == "6608" ]] || {
  echo "refusing port $mysql_port; this workload is restricted to MySQL 8 port 6608" >&2
  exit 64
}
[[ "$database" =~ ^[A-Za-z0-9_]+$ && "$table_prefix" =~ ^[A-Za-z0-9_]+$ ]] || {
  echo "MYSQL_DB and TABLE_PREFIX may contain only ASCII letters, digits, and underscores" >&2
  exit 64
}
[[ "$tables" =~ ^[1-9][0-9]*$ ]] || { echo "TABLES must be a positive integer" >&2; exit 64; }

mysql_args=(--protocol=tcp --host="$mysql_host" --port="$mysql_port"
            --user="$mysql_user" --batch --skip-column-names
            --default-character-set=utf8mb4)
mysql_exec() {
  MYSQL_PWD="$mysql_password" "$mysql_cli" "${mysql_args[@]}" -e "$1"
}

serving=$(mysql_exec "SHOW GLOBAL STATUS LIKE 'Percona_raft_serving'" | awk '{print $2}')
leader_id=$(mysql_exec "SHOW GLOBAL STATUS LIKE 'Percona_raft_leader_id'" | awk '{print $2}')
if [[ "$serving" != "ON" || -z "$leader_id" || "$leader_id" == "0" ]]; then
  echo "target $mysql_host:$mysql_port is not a serving leader (serving=$serving, leader_id=$leader_id)" >&2
  exit 1
fi

echo "adding $index_name on $database.${table_prefix}1..${table_prefix}${tables} via schema transition at $mysql_host:$mysql_port"
for ((i = 1; i <= tables; ++i)); do
  table="${table_prefix}${i}"
  existing=$(mysql_exec "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA='${database}' AND TABLE_NAME='${table}' AND INDEX_NAME='${index_name}' AND SEQ_IN_INDEX=1 AND COLUMN_NAME='c_varchar' AND SUB_PART IS NULL")
  if [[ "$existing" == "1" ]]; then
    echo "skip $database.$table: index already present"
    continue
  fi

  named_index_parts=$(mysql_exec "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA='${database}' AND TABLE_NAME='${table}' AND INDEX_NAME='${index_name}'")
  if [[ "$named_index_parts" != "0" ]]; then
    echo "index $index_name exists on $database.$table with a different shape" >&2
    exit 1
  fi

  ddl="ALTER TABLE \`${database}\`.\`${table}\` ADD INDEX \`${index_name}\` (\`c_varchar\`)"
  result=$(mysql_exec "SELECT JSON_UNQUOTE(JSON_EXTRACT(CAST(percona_raft_schema_transition('${ddl}') AS JSON), '\$.result'))")
  if [[ "$result" != "APPLIED" ]]; then
    echo "schema transition failed on $database.$table: result=$result" >&2
    exit 1
  fi

  verified=$(mysql_exec "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA='${database}' AND TABLE_NAME='${table}' AND INDEX_NAME='${index_name}' AND SEQ_IN_INDEX=1 AND COLUMN_NAME='c_varchar' AND SUB_PART IS NULL")
  [[ "$verified" == "1" ]] || {
    echo "transition returned APPLIED but $index_name was not found on $database.$table" >&2
    exit 1
  }
  echo "added $database.$table"
done

echo "c_varchar_index_setup=PASS tables=$tables index=$index_name leader_id=$leader_id"
