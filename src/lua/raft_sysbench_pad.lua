#!/usr/bin/env sysbench
-- Sysbench small-row table workload for Percona Raft.
-- The table follows sysbench's id/k/c/pad shape. pad is VARCHAR(32768)
-- (ASCII bytes) so each measured transaction can write 1KiB..32KiB payloads.
-- Schema creation is deliberately separate and must use raft_schema.sh.

if sysbench.cmdline.command == nil then
   error("command required: ddl | prepare | run", 0)
end

sysbench.cmdline.options = {
   schema_db = {"Schema/database name", "test"},
   table_prefix = {"Table prefix", "sbtest"},
   tables = {"Number of tables", 64},
   table_size = {"Rows per table", 500000},
   row_length = {"pad bytes for prepare/run (1..32768)", 1024},
   batch = {"Rows per multi-value INSERT", 500},
   request_namespace = {"Raft request namespace", "sysbench_pad"},
}

local function check_options()
   local opts = sysbench.opt
   if opts.schema_db == "" or opts.schema_db:find("[^%w_$]") then
      error("schema_db must be a simple SQL identifier", 0)
   end
   if opts.table_prefix == "" or opts.table_prefix:find("[^%w_$]") then
      error("table_prefix must be a simple SQL identifier", 0)
   end
   if opts.tables < 1 or opts.table_size < 1 then
      error("tables and table_size must be positive", 0)
   end
   if opts.row_length < 1 or opts.row_length > 32768 then
      error("row_length must be in 1..32768 bytes", 0)
   end
   if opts.batch < 1 or opts.batch > 5000 then
      error("batch must be in 1..5000", 0)
   end
end

local function fq_table(n)
   return string.format("`%s`.`%s%d`",
                        sysbench.opt.schema_db, sysbench.opt.table_prefix, n)
end

local function ddl_for(n)
   return string.format(
      "CREATE TABLE `%s`.`%s%d` (" ..
      "`id` INT NOT NULL AUTO_INCREMENT," ..
      "`k` INT NOT NULL DEFAULT '0'," ..
      "`c` CHAR(120) NOT NULL DEFAULT ''," ..
      "`pad` VARCHAR(32768) CHARACTER SET ascii NOT NULL DEFAULT ''," ..
      "PRIMARY KEY (`id`), KEY `k_1` (`k`)" ..
      ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
      sysbench.opt.schema_db, sysbench.opt.table_prefix, n)
end

function cmd_ddl()
   check_options()
   for i = 1, sysbench.opt.tables do
      print(ddl_for(i) .. ";")
   end
end

local function request_token(con)
   local token = con:query_row("SELECT REPLACE(UUID(), '-', '')")
   if token == nil or token == "" then
      error("could not obtain UUID for unique Raft request IDs", 0)
   end
   return token
end

function cmd_prepare()
   check_options()
   local drv = sysbench.sql.driver()
   assert(drv:name() == "mysql", "prepare is currently MySQL only")
   local con = drv:connect()
   local token = request_token(con)
   con:query(string.format("SET SESSION percona_raft_request_namespace = '%s'",
                           sysbench.opt.request_namespace))

   local thread_count = sysbench.opt.threads
   for table_num = sysbench.tid % thread_count + 1,
                   sysbench.opt.tables, thread_count do
      local fq = fq_table(table_num)
      print(string.format("Loading %d rows into %s (pad=%d bytes)",
                          sysbench.opt.table_size, fq, sysbench.opt.row_length))
      local batch_no = 0
      for first_id = 1, sysbench.opt.table_size, sysbench.opt.batch do
         batch_no = batch_no + 1
         local last_id = math.min(first_id + sysbench.opt.batch - 1,
                                  sysbench.opt.table_size)
         local values = {}
         for id = first_id, last_id do
            local k = sysbench.rand.uniform(1, sysbench.opt.table_size)
            values[#values + 1] = string.format(
               "(%d,%d,REPEAT('c',120),REPEAT('a',%d))",
               id, k, sysbench.opt.row_length)
         end
         local request_id = string.format("%s-prep-t%d-tab%d-b%d",
                                          token, sysbench.tid, table_num, batch_no)
         con:query(string.format(
            "SET SESSION percona_raft_request_id = '%s'", request_id))
         con:query("BEGIN")
         con:query(string.format(
            "INSERT INTO %s (`id`,`k`,`c`,`pad`) VALUES %s",
            fq, table.concat(values, ",")))
         con:query("COMMIT")
      end
   end
   con:disconnect()
end

local con
local token
local seq = 0
local stmt_update
local param_k
local param_id
local fq

function thread_init()
   check_options()
   local drv = sysbench.sql.driver()
   con = drv:connect()
   token = request_token(con)
   con:query(string.format("SET SESSION percona_raft_request_namespace = '%s'",
                           sysbench.opt.request_namespace))
   local table_num = sysbench.tid % sysbench.opt.tables + 1
   fq = fq_table(table_num)
   stmt_update = con:prepare(string.format(
      "UPDATE %s SET `k`=?, `pad`=REPEAT('a',%d) WHERE `id`=?",
      fq, sysbench.opt.row_length))
   param_k = stmt_update:bind_create(sysbench.sql.type.INT)
   param_id = stmt_update:bind_create(sysbench.sql.type.INT)
   stmt_update:bind_param(param_k, param_id)
end

function event()
   seq = seq + 1
   local id = sysbench.rand.uniform(1, sysbench.opt.table_size)
   local k = sysbench.rand.uniform(1, sysbench.opt.table_size)
   local request_id = string.format("%s-t%d-n%d", token, sysbench.tid, seq)
   con:query(string.format("SET SESSION percona_raft_request_id = '%s'",
                           request_id))
   con:query("BEGIN")
   param_k:set(k)
   param_id:set(id)
   stmt_update:execute()
   con:query("COMMIT")
end

function thread_done()
   if stmt_update ~= nil then stmt_update:close() end
   if con ~= nil then con:disconnect() end
end

sysbench.cmdline.commands = {
   ddl = {cmd_ddl},
   prepare = {cmd_prepare, sysbench.cmdline.PARALLEL_COMMAND}
}
