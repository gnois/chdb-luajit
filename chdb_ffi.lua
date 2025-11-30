local ffi = require("ffi")

ffi.cdef[[
    // Return state enumeration
    typedef enum chdb_state {
        CHDBSuccess = 0,
        CHDBError = 1
    } chdb_state;

    // Deprecated structs (still included for compatibility)
    struct local_result {
        char *buf;
        size_t len;
        void *_vec;
        double elapsed;
        uint64_t rows_read;
        uint64_t bytes_read;
    };

    struct local_result_v2 {
        char *buf;
        size_t len;
        void *_vec;
        double elapsed;
        uint64_t rows_read;
        uint64_t bytes_read;
        char *error_message;
    };

    struct chdb_conn {
        void *server;
        bool connected;
        void *queue;
    };

    typedef struct {
        void *internal_data;
    } chdb_streaming_result;

    // Opaque handles for modern API
    typedef struct chdb_result_ {
        void *internal_data;
    } chdb_result;

    typedef struct chdb_connection_ {
        void *internal_data;
    } *chdb_connection;

    typedef struct chdb_arrow_stream_ {
        void *internal_data;
    } *chdb_arrow_stream;

    typedef struct chdb_arrow_schema_ {
        void *internal_data;
    } *chdb_arrow_schema;

    typedef struct chdb_arrow_array_ {
        void *internal_data;
    } *chdb_arrow_array;

    //===--------------------------------------------------------------------===//
    // Deprecated API (for backwards compatibility)
    //===--------------------------------------------------------------------===//

    struct local_result *query_stable(int argc, char **argv);
    void free_result(struct local_result *result);

    struct local_result_v2 *query_stable_v2(int argc, char **argv);
    void free_result_v2(struct local_result_v2 *result);

    struct chdb_conn **connect_chdb(int argc, char **argv);
    void close_conn(struct chdb_conn **conn);

    struct local_result_v2 *query_conn(
        struct chdb_conn *conn,
        const char *query,
        const char *format
    );

    struct local_result_v2 *query_conn_n(
        struct chdb_conn *conn,
        const char *query,
        size_t query_len,
        const char *format,
        size_t format_len
    );

    chdb_streaming_result *query_conn_streaming(
        struct chdb_conn *conn,
        const char *query,
        const char *format
    );

    chdb_streaming_result *query_conn_streaming_n(
        struct chdb_conn *conn,
        const char *query,
        size_t query_len,
        const char *format,
        size_t format_len
    );

    const char *chdb_streaming_result_error(chdb_streaming_result *result);

    struct local_result_v2 *chdb_streaming_fetch_result(
        struct chdb_conn *conn,
        chdb_streaming_result *result
    );

    void chdb_streaming_cancel_query(
        struct chdb_conn *conn,
        chdb_streaming_result *result
    );

    void chdb_destroy_result(chdb_streaming_result *result);

    //===--------------------------------------------------------------------===//
    // Modern API
    //===--------------------------------------------------------------------===//

    chdb_connection *chdb_connect(int argc, char **argv);
    void chdb_close_conn(chdb_connection *conn);

    chdb_result *chdb_query(
        chdb_connection conn,
        const char *query,
        const char *format
    );

    chdb_result *chdb_query_n(
        chdb_connection conn,
        const char *query,
        size_t query_len,
        const char *format,
        size_t format_len
    );

    chdb_result *chdb_query_cmdline(int argc, char **argv);

    chdb_result *chdb_stream_query(
        chdb_connection conn,
        const char *query,
        const char *format
    );

    chdb_result *chdb_stream_query_n(
        chdb_connection conn,
        const char *query,
        size_t query_len,
        const char *format,
        size_t format_len
    );

    chdb_result *chdb_stream_fetch_result(
        chdb_connection conn,
        chdb_result *result
    );

    void chdb_stream_cancel_query(
        chdb_connection conn,
        chdb_result *result
    );

    void chdb_destroy_query_result(chdb_result *result);

    // Result accessor functions
    char *chdb_result_buffer(chdb_result *result);
    size_t chdb_result_length(chdb_result *result);
    double chdb_result_elapsed(chdb_result *result);
    uint64_t chdb_result_rows_read(chdb_result *result);
    uint64_t chdb_result_bytes_read(chdb_result *result);
    uint64_t chdb_result_storage_rows_read(chdb_result *result);
    uint64_t chdb_result_storage_bytes_read(chdb_result *result);
    const char *chdb_result_error(chdb_result *result);

    //===--------------------------------------------------------------------===//
    // Arrow Integration
    //===--------------------------------------------------------------------===//

    chdb_state chdb_arrow_scan(
        chdb_connection conn,
        const char *table_name,
        chdb_arrow_stream arrow_stream
    );

    chdb_state chdb_arrow_array_scan(
        chdb_connection conn,
        const char *table_name,
        chdb_arrow_schema arrow_schema,
        chdb_arrow_array arrow_array
    );

    chdb_state chdb_arrow_unregister_table(
        chdb_connection conn,
        const char *table_name
    );
]]

-- Load the chDB library
-- Adjust the library name/path as needed for your system
local chdb = ffi.load("chdb")

-- Helper function to convert Lua table to char** argv
local function make_argv(args)
    local argc = #args
    local argv = ffi.new("char*[?]", argc)
    for i = 1, argc do
        argv[i-1] = ffi.new("char[?]", #args[i] + 1, args[i])
    end
    return argc, argv
end

-- High-level Lua wrapper
local M = {
    -- Constants
    CHDBSuccess = 0,
    CHDBError = 1,
}

-- Modern API wrapper
function M.connect(args)
    args = args or {}
    local argc, argv = make_argv(args)
    local conn_ptr = chdb.chdb_connect(argc, argv)
    if conn_ptr == nil then
        return nil, "Failed to create connection"
    end
    return conn_ptr[0]
end

function M.close(conn)
    if conn ~= nil then
        local conn_ptr = ffi.new("chdb_connection[1]", conn)
        chdb.chdb_close_conn(conn_ptr)
    end
end

function M.query(conn, query, format)
    format = format or "CSV"
    local result = chdb.chdb_query(conn, query, format)
    return result
end

function M.query_n(conn, query, format)
    format = format or "CSV"
    local result = chdb.chdb_query_n(
        conn,
        query, #query,
        format, #format
    )
    return result
end

function M.stream_query(conn, query, format)
    format = format or "CSV"
    return chdb.chdb_stream_query(conn, query, format)
end

function M.stream_fetch(conn, result)
    return chdb.chdb_stream_fetch_result(conn, result)
end

function M.stream_cancel(conn, result)
    chdb.chdb_stream_cancel_query(conn, result)
end

function M.destroy_result(result)
    if result ~= nil then
        chdb.chdb_destroy_query_result(result)
    end
end

-- Result accessor functions
function M.result_buffer(result)
    local buf = chdb.chdb_result_buffer(result)
    local len = chdb.chdb_result_length(result)
    if buf ~= nil and len > 0 then
        return ffi.string(buf, len)
    end
    return nil
end

function M.result_error(result)
    local err = chdb.chdb_result_error(result)
    if err ~= nil then
        return ffi.string(err)
    end
    return nil
end

function M.result_elapsed(result)
    return chdb.chdb_result_elapsed(result)
end

function M.result_rows_read(result)
    return tonumber(chdb.chdb_result_rows_read(result))
end

function M.result_bytes_read(result)
    return tonumber(chdb.chdb_result_bytes_read(result))
end

function M.result_storage_rows_read(result)
    return tonumber(chdb.chdb_result_storage_rows_read(result))
end

function M.result_storage_bytes_read(result)
    return tonumber(chdb.chdb_result_storage_bytes_read(result))
end

-- Arrow integration
function M.arrow_scan(conn, table_name, arrow_stream)
    return chdb.chdb_arrow_scan(conn, table_name, arrow_stream)
end

function M.arrow_array_scan(conn, table_name, arrow_schema, arrow_array)
    return chdb.chdb_arrow_array_scan(conn, table_name, arrow_schema, arrow_array)
end

function M.arrow_unregister_table(conn, table_name)
    return chdb.chdb_arrow_unregister_table(conn, table_name)
end

-- Convenience function for simple queries
function M.execute(query, format, args)
    format = format or "CSV"
    args = args or {}

    local conn = M.connect(args)
    if not conn then
        return nil, "Failed to connect"
    end

    local result = M.query(conn, query, format)
    local data = M.result_buffer(result)
    local err = M.result_error(result)
    local elapsed = M.result_elapsed(result)
    local rows = M.result_rows_read(result)

    M.destroy_result(result)
    M.close(conn)

    if err then
        return nil, err
    end

    return {
        data = data,
        elapsed = elapsed,
        rows = rows
    }
end

return M