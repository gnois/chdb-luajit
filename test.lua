local chdb = require("chdb_ffi")

-- Simple query
local result, err = chdb.execute("SELECT 1", "CSV")
if result then
    print(result.data)
    print("Elapsed:", result.elapsed, "seconds")
    print("Rows:", result.rows)
end

-- Manual connection management
local conn = chdb.connect({"--path=/tmp/chdb"})
local result = chdb.query(conn, "SELECT * FROM system.tables", "JSONEachRow")
local data = chdb.result_buffer(result)
local err = chdb.result_error(result)

if data then
    print(data)
end

chdb.destroy_result(result)
chdb.close(conn)