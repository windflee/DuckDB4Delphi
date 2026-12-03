unit DuckDB.API;
{ DuckDB C API bindings (dynamic loading) - targets DuckDB 2.0.x (duckdb.dll / libduckdb) }
interface

uses System.SysUtils;

type
  idx_t = UInt64;
  duckdb_state = Integer;           // 0 = DuckDBSuccess, 1 = DuckDBError
  duckdb_type  = Integer;
  duckdb_database           = Pointer;
  duckdb_connection         = Pointer;
  duckdb_config             = Pointer;
  duckdb_prepared_statement = Pointer;
  duckdb_appender           = Pointer;
  duckdb_data_chunk         = Pointer;
  duckdb_vector             = Pointer;
  duckdb_logical_type       = Pointer;
  PUInt64Arr = ^UInt64;

  duckdb_result = record            // opaque - accessed only through API functions
    deprecated_column_count: idx_t;
    deprecated_row_count: idx_t;
    deprecated_rows_changed: idx_t;
    deprecated_columns: Pointer;
    deprecated_error_message: PAnsiChar;
    internal_data: Pointer;
  end;

  duckdb_string_t = record          // 16 bytes
    case Integer of
      0: (Length: UInt32; Inlined: array[0..11] of AnsiChar);
      1: (Len2: UInt32; Prefix: array[0..3] of AnsiChar; Ptr: PAnsiChar);
  end;
  pduckdb_string_t = ^duckdb_string_t;

  duckdb_hugeint = record Lower: UInt64; Upper: Int64; end;

const
  DuckDBSuccess = 0;
  DUCKDB_TYPE_BOOLEAN = 1;  DUCKDB_TYPE_TINYINT = 2;  DUCKDB_TYPE_SMALLINT = 3;
  DUCKDB_TYPE_INTEGER = 4;  DUCKDB_TYPE_BIGINT = 5;   DUCKDB_TYPE_UTINYINT = 6;
  DUCKDB_TYPE_USMALLINT = 7; DUCKDB_TYPE_UINTEGER = 8; DUCKDB_TYPE_UBIGINT = 9;
  DUCKDB_TYPE_FLOAT = 10;   DUCKDB_TYPE_DOUBLE = 11;  DUCKDB_TYPE_TIMESTAMP = 12;
  DUCKDB_TYPE_DATE = 13;    DUCKDB_TYPE_TIME = 14;    DUCKDB_TYPE_INTERVAL = 15;
  DUCKDB_TYPE_HUGEINT = 16; DUCKDB_TYPE_VARCHAR = 17; DUCKDB_TYPE_BLOB = 18;
  DUCKDB_TYPE_DECIMAL = 19; DUCKDB_TYPE_TIMESTAMP_S = 20; DUCKDB_TYPE_TIMESTAMP_MS = 21;
  DUCKDB_TYPE_TIMESTAMP_NS = 22; DUCKDB_TYPE_ENUM = 23; DUCKDB_TYPE_UUID = 27;
  DUCKDB_TYPE_TIMESTAMP_TZ = 31;

var
  duckdb_library_version: function: PAnsiChar; cdecl;
  duckdb_create_config: function(out config: duckdb_config): duckdb_state; cdecl;
  duckdb_set_config: function(config: duckdb_config; name, option: PAnsiChar): duckdb_state; cdecl;
  duckdb_destroy_config: procedure(var config: duckdb_config); cdecl;
  duckdb_open_ext: function(path: PAnsiChar; out db: duckdb_database; config: duckdb_config; out err: PAnsiChar): duckdb_state; cdecl;
  duckdb_close: procedure(var db: duckdb_database); cdecl;
  duckdb_connect: function(db: duckdb_database; out conn: duckdb_connection): duckdb_state; cdecl;
  duckdb_disconnect: procedure(var conn: duckdb_connection); cdecl;
  duckdb_interrupt: procedure(conn: duckdb_connection); cdecl;
  duckdb_free: procedure(p: Pointer); cdecl;

  duckdb_query: function(conn: duckdb_connection; sql: PAnsiChar; out res: duckdb_result): duckdb_state; cdecl;
  duckdb_destroy_result: procedure(var res: duckdb_result); cdecl;
  duckdb_result_error: function(var res: duckdb_result): PAnsiChar; cdecl;
  duckdb_column_count: function(var res: duckdb_result): idx_t; cdecl;
  duckdb_rows_changed: function(var res: duckdb_result): idx_t; cdecl;
  duckdb_column_name: function(var res: duckdb_result; col: idx_t): PAnsiChar; cdecl;
  duckdb_column_type: function(var res: duckdb_result; col: idx_t): duckdb_type; cdecl;
  duckdb_column_logical_type: function(var res: duckdb_result; col: idx_t): duckdb_logical_type; cdecl;
  duckdb_destroy_logical_type: procedure(var t: duckdb_logical_type); cdecl;
  duckdb_decimal_scale: function(t: duckdb_logical_type): Byte; cdecl;
  duckdb_decimal_internal_type: function(t: duckdb_logical_type): duckdb_type; cdecl;

  duckdb_fetch_chunk: function(res: duckdb_result): duckdb_data_chunk; cdecl;   // result passed by value
  duckdb_destroy_data_chunk: procedure(var chunk: duckdb_data_chunk); cdecl;
  duckdb_data_chunk_get_size: function(chunk: duckdb_data_chunk): idx_t; cdecl;
  duckdb_data_chunk_get_vector: function(chunk: duckdb_data_chunk; col: idx_t): duckdb_vector; cdecl;
  duckdb_vector_get_data: function(v: duckdb_vector): Pointer; cdecl;
  duckdb_vector_get_validity: function(v: duckdb_vector): PUInt64Arr; cdecl;

  duckdb_prepare: function(conn: duckdb_connection; sql: PAnsiChar; out stmt: duckdb_prepared_statement): duckdb_state; cdecl;
  duckdb_prepare_error: function(stmt: duckdb_prepared_statement): PAnsiChar; cdecl;
  duckdb_destroy_prepare: procedure(var stmt: duckdb_prepared_statement); cdecl;
  duckdb_bind_boolean: function(stmt: duckdb_prepared_statement; idx: idx_t; v: Boolean): duckdb_state; cdecl;
  duckdb_bind_int64: function(stmt: duckdb_prepared_statement; idx: idx_t; v: Int64): duckdb_state; cdecl;
  duckdb_bind_double: function(stmt: duckdb_prepared_statement; idx: idx_t; v: Double): duckdb_state; cdecl;
  duckdb_bind_varchar: function(stmt: duckdb_prepared_statement; idx: idx_t; v: PAnsiChar): duckdb_state; cdecl;
  duckdb_bind_null: function(stmt: duckdb_prepared_statement; idx: idx_t): duckdb_state; cdecl;
  duckdb_execute_prepared: function(stmt: duckdb_prepared_statement; out res: duckdb_result): duckdb_state; cdecl;

  duckdb_appender_create: function(conn: duckdb_connection; schema, table: PAnsiChar; out app: duckdb_appender): duckdb_state; cdecl;
  duckdb_appender_error: function(app: duckdb_appender): PAnsiChar; cdecl;
  duckdb_appender_flush: function(app: duckdb_appender): duckdb_state; cdecl;
  duckdb_appender_destroy: function(var app: duckdb_appender): duckdb_state; cdecl;
  duckdb_appender_end_row: function(app: duckdb_appender): duckdb_state; cdecl;
  duckdb_append_bool: function(app: duckdb_appender; v: Boolean): duckdb_state; cdecl;
  duckdb_append_int64: function(app: duckdb_appender; v: Int64): duckdb_state; cdecl;
  duckdb_append_double: function(app: duckdb_appender; v: Double): duckdb_state; cdecl;
  duckdb_append_varchar: function(app: duckdb_appender; v: PAnsiChar): duckdb_state; cdecl;
  duckdb_append_null: function(app: duckdb_appender): duckdb_state; cdecl;

function DuckDBLoadLibrary(const ALibPath: string = ''): Boolean;
procedure DuckDBUnloadLibrary;
function DuckDBLoaded: Boolean;
function DuckStr(const S: pduckdb_string_t): UTF8String;

implementation

{$IFDEF MSWINDOWS}
uses Winapi.Windows;
{$ENDIF}

const
{$IF DEFINED(MSWINDOWS)} DefaultLib = 'duckdb.dll';
{$ELSEIF DEFINED(MACOS)} DefaultLib = 'libduckdb.dylib';
{$ELSE} DefaultLib = 'libduckdb.so'; {$IFEND}

var hLib: HMODULE = 0;

function DuckDBLoaded: Boolean; begin Result := hLib <> 0; end;

function DuckStr(const S: pduckdb_string_t): UTF8String;
begin
  if S^.Length <= 12 then SetString(Result, PAnsiChar(@S^.Inlined[0]), S^.Length)
  else SetString(Result, S^.Ptr, S^.Length);
end;

function DuckDBLoadLibrary(const ALibPath: string): Boolean;
  procedure B(var P; const N: string);
  begin
    Pointer(P) := GetProcAddress(hLib, PChar(N));
    if Pointer(P) = nil then raise Exception.CreateFmt('DuckDB: entry point "%s" not found', [N]);
  end;
var Lib: string;
begin
  if hLib <> 0 then Exit(True);
  Lib := ALibPath; if Lib = '' then Lib := DefaultLib;
  hLib := SafeLoadLibrary(Lib);
  if hLib = 0 then raise Exception.CreateFmt('Cannot load DuckDB library "%s"', [Lib]);
  B(duckdb_library_version,'duckdb_library_version'); B(duckdb_create_config,'duckdb_create_config');
  B(duckdb_set_config,'duckdb_set_config'); B(duckdb_destroy_config,'duckdb_destroy_config');
  B(duckdb_open_ext,'duckdb_open_ext'); B(duckdb_close,'duckdb_close');
  B(duckdb_connect,'duckdb_connect'); B(duckdb_disconnect,'duckdb_disconnect');
  B(duckdb_interrupt,'duckdb_interrupt'); B(duckdb_free,'duckdb_free');
  B(duckdb_query,'duckdb_query'); B(duckdb_destroy_result,'duckdb_destroy_result');
  B(duckdb_result_error,'duckdb_result_error'); B(duckdb_column_count,'duckdb_column_count');
  B(duckdb_rows_changed,'duckdb_rows_changed'); B(duckdb_column_name,'duckdb_column_name');
  B(duckdb_column_type,'duckdb_column_type'); B(duckdb_column_logical_type,'duckdb_column_logical_type');
  B(duckdb_destroy_logical_type,'duckdb_destroy_logical_type');
  B(duckdb_decimal_scale,'duckdb_decimal_scale'); B(duckdb_decimal_internal_type,'duckdb_decimal_internal_type');
  B(duckdb_fetch_chunk,'duckdb_fetch_chunk'); B(duckdb_destroy_data_chunk,'duckdb_destroy_data_chunk');
  B(duckdb_data_chunk_get_size,'duckdb_data_chunk_get_size'); B(duckdb_data_chunk_get_vector,'duckdb_data_chunk_get_vector');
  B(duckdb_vector_get_data,'duckdb_vector_get_data'); B(duckdb_vector_get_validity,'duckdb_vector_get_validity');
  B(duckdb_prepare,'duckdb_prepare'); B(duckdb_prepare_error,'duckdb_prepare_error');
  B(duckdb_destroy_prepare,'duckdb_destroy_prepare');
  B(duckdb_bind_boolean,'duckdb_bind_boolean'); B(duckdb_bind_int64,'duckdb_bind_int64');
  B(duckdb_bind_double,'duckdb_bind_double'); B(duckdb_bind_varchar,'duckdb_bind_varchar');
  B(duckdb_bind_null,'duckdb_bind_null'); B(duckdb_execute_prepared,'duckdb_execute_prepared');
  B(duckdb_appender_create,'duckdb_appender_create'); B(duckdb_appender_error,'duckdb_appender_error');
  B(duckdb_appender_flush,'duckdb_appender_flush'); B(duckdb_appender_destroy,'duckdb_appender_destroy');
  B(duckdb_appender_end_row,'duckdb_appender_end_row'); B(duckdb_append_bool,'duckdb_append_bool');
  B(duckdb_append_int64,'duckdb_append_int64'); B(duckdb_append_double,'duckdb_append_double');
  B(duckdb_append_varchar,'duckdb_append_varchar'); B(duckdb_append_null,'duckdb_append_null');
  Result := True;
end;

procedure DuckDBUnloadLibrary;
begin
  if hLib <> 0 then begin FreeLibrary(hLib); hLib := 0; end;
end;

initialization
finalization
  DuckDBUnloadLibrary;
end.
