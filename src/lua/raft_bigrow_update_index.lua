-- Update the secondary index on c_varchar for the existing Raft big-row tables.
--
-- This workload assumes `idx_raft_c_varchar` has already been added to every
-- selected table through PERCONA_RAFT_SCHEMA_TRANSITION(). It changes c_varchar
-- only. c_pad is read in the row-length predicate so each run can target rows
-- whose existing BLOB payload has the requested size; the script never writes
-- c_pad.
--
-- Example:
--   /data/sysbench/src/sysbench /data/sysbench/src/lua/raft_bigrow_update_index.lua \
--     --target=raft --threads=16 --time=180 --tables=128 --table-size=10000 \
--     --row-length=65536 --mysql-db=test --schema-db=test --table-prefix=sbtest \
--     --mysql-host=10.188.62.79 --mysql-port=6608 --mysql-user=root \
--     --mysql-password=root run

if sysbench.cmdline.command == nil then
  error("command is required: run (tables and the c_varchar index must already exist)", 0)
end

sysbench.cmdline.options = {
  tables = { "number of existing tables", 128 },
  table_prefix = { "existing table name prefix", "sbtest" },
  table_size = { "number of existing c_long values per table", 10000 },
  row_length = { "target existing OCTET_LENGTH(c_pad), in bytes", 65536 },
  schema_db = { "schema containing the existing tables", "test" },
  request_namespace = { "Raft request namespace", "sysbench-update-index" },
}

local con
local stmt_update
local param_varchar
local param_pk
local connection_token
local thread_id
local seq = 0
local fq
local eligible_pks

local function validate_options()
  if sysbench.opt.tables < 1 or sysbench.opt.table_size < 1 then
    error("--tables and --table-size must be greater than zero")
  end
  if sysbench.opt.threads > sysbench.opt.tables then
    error("--threads must not exceed --tables so each worker owns a table")
  end
  if sysbench.opt.row_length < 1 then
    error("--row-length must be greater than zero")
  end
  if not sysbench.opt.table_prefix:match("^[A-Za-z0-9_]+$") or
     not sysbench.opt.schema_db:match("^[A-Za-z0-9_]+$") then
    error("--schema-db and --table-prefix may contain only ASCII letters, digits, and underscores")
  end
  if not sysbench.opt.request_namespace:match("^[A-Za-z0-9_.-]+$") then
    error("--request-namespace may contain only ASCII letters, digits, dot, and dash")
  end
end

function thread_init()
  validate_options()
  local drv = sysbench.sql.driver()
  con = drv:connect()
  thread_id = sysbench.tid
  seq = 0

  local db = sysbench.opt.schema_db
  if db == "" then
    local current = con:query_row("SELECT DATABASE()")
    if current == nil or current == "" then
      error("set --schema-db or --mysql-db", 0)
    end
    db = current
  end

  local table_number = thread_id % sysbench.opt.tables + 1
  fq = string.format("%s.%s%d", db, sysbench.opt.table_prefix, table_number)

  local has_index = con:query_row(string.format(
    "SELECT COUNT(*) FROM information_schema.STATISTICS " ..
    "WHERE TABLE_SCHEMA = '%s' AND TABLE_NAME = '%s%d' " ..
    "AND INDEX_NAME = 'idx_raft_c_varchar' AND SEQ_IN_INDEX = 1 " ..
    "AND COLUMN_NAME = 'c_varchar' AND SUB_PART IS NULL",
    db, sysbench.opt.table_prefix, table_number))
  if tonumber(has_index) ~= 1 then
    error(string.format("%s is missing full secondary index idx_raft_c_varchar(c_varchar)",
                        fq), 0)
  end

  connection_token = con:query_row("SELECT REPLACE(UUID(), '-', '')")
  if connection_token == nil or connection_token == "" then
    error("SELECT UUID() failed; cannot create unique request identities", 0)
  end

  local ok, err = pcall(function()
    con:query(string.format("SET SESSION percona_raft_request_namespace = '%s'",
                            sysbench.opt.request_namespace))
  end)
  if not ok then
    error("instance does not expose percona_raft_request_namespace: " ..
          tostring(err), 0)
  end

  -- Collect the PKs for this row-length cohort once, before the timed loop.
  -- c_pad is only read here; the DML below updates c_varchar alone.
  con:query("SET SESSION group_concat_max_len = 1048576")
  local pk_list = con:query_row(string.format(
    "SELECT GROUP_CONCAT(c_long ORDER BY c_long SEPARATOR ',') FROM %s " ..
    "WHERE c_long BETWEEN 1 AND %d AND OCTET_LENGTH(c_pad) = %d",
    fq, sysbench.opt.table_size, sysbench.opt.row_length))
  if pk_list == nil or pk_list == "" then
    error(string.format("%s has no rows with c_pad length %d in c_long range 1..%d",
                        fq, sysbench.opt.row_length, sysbench.opt.table_size), 0)
  end
  eligible_pks = {}
  for pk in string.gmatch(pk_list, "[^,]+") do
    eligible_pks[#eligible_pks + 1] = tonumber(pk)
  end
  if #eligible_pks == 0 then
    error(string.format("%s has no rows in requested c_pad length cohort", fq), 0)
  end

  stmt_update = con:prepare(string.format(
    "UPDATE %s SET c_varchar = ? WHERE c_long = ?", fq))
  param_varchar = stmt_update:bind_create(sysbench.sql.type.VARCHAR, 255)
  param_pk = stmt_update:bind_create(sysbench.sql.type.INT)
  stmt_update:bind_param(param_varchar, param_pk)
end

function event()
  seq = seq + 1

  -- c_varchar is indexed by idx_raft_c_varchar. A distinct value on each event
  -- forces an index-key change. The row-length predicate selects the requested
  -- pre-existing big-row cohort without changing its BLOB value.
  local value = string.format("raftidx_%s_t%d_n%d", connection_token,
                              thread_id, seq)
  local request_id = string.format("%s-t%d-n%d", connection_token,
                                   thread_id, seq)
  local pk = eligible_pks[sysbench.rand.uniform(1, #eligible_pks)]

  con:query(string.format("SET SESSION percona_raft_request_id = '%s'",
                          request_id))
  con:query("BEGIN")
  param_varchar:set(value)
  param_pk:set(pk)
  stmt_update:execute()
  con:query("COMMIT")
end

function thread_done()
  if stmt_update ~= nil then
    stmt_update:close()
  end
  if con ~= nil then
    con:disconnect()
  end
end
