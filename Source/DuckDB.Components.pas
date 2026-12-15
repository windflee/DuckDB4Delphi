unit DuckDB.Components;
{ DuckDB non-visual components (VCL & FMX):
  TDuckDBConnection - database + connection (file or :memory:, config options)
  TDuckDBQuery      - TFDMemTable descendant, buffered result set, data-aware
  TDuckDBCommand    - execute DDL/DML with parameters
  TDuckDBAppender   - high-speed bulk insert }
interface

uses
  System.SysUtils, System.Classes, System.Variants, Data.DB,
  FireDAC.Comp.Client, FireDAC.Stan.Intf, FireDAC.Stan.Option, FireDAC.Stan.Param,
  DuckDB.API;

type
  EDuckDBError = class(Exception);

  { Tracks a duckdb_database handle shared by one or more TDuckDBConnection
    instances - either explicitly (via the ShareWith property) or automatically
    (several connections using the same ":memory:NAME" Database value) - so
    they each get their own duckdb_connection cursor but see the same in-memory
    or on-disk data. RefCount starts at 1 when the owning instance opens the
    database; duckdb_close only happens once every sharing connection has closed.
    NamedKey is '' for an anonymous/ShareWith-only database, or the "NAME" part
    of ":memory:NAME" when this entry lives in the process-wide named-memory
    registry (see NamedMemoryDBs below). }
  TDuckDBSharedDB = class
  public
    DB: duckdb_database;
    RefCount: Integer;       // counts live TDuckDBConnection cursors only - see
                              // NamedMemoryDBs below for why a named entry outlives this
    NamedKey: string;
    constructor Create(ADB: duckdb_database; const AKey: string = '');
  end;


  TDuckDBConnection = class(TComponent)
  private
    FDB: duckdb_database;
    FConn: duckdb_connection;
    FDatabase: string;
    FLibraryPath: string;
    FOptions: TStrings;
    FReadOnly: Boolean;
    FStreamedConnected: Boolean;
    FShareWith: TDuckDBConnection;
    FShared: TDuckDBSharedDB;        // non-nil once Open has run, shared or not
    FNamedKey: string;               // non-'' if FShared is registered under NamedMemoryDBs
    FBeforeConnect, FAfterConnect, FAfterDisconnect: TNotifyEvent;
    function GetConnected: Boolean;
    procedure SetConnected(const Value: Boolean);
    procedure SetOptions(const Value: TStrings);
    function GetVersion: string;
    procedure SetShareWith(const Value: TDuckDBConnection);
  protected
    procedure Loaded; override;
    procedure Notification(AComponent: TComponent; Operation: TOperation); override;
  public
    constructor Create(AOwner: TComponent); override;
    destructor Destroy; override;
    procedure Open;
    procedure Close;
    function ExecSQL(const ASQL: string): Int64; overload;
    function ExecSQL(const ASQL: string; const AParams: array of Variant): Int64; overload;
    function ExecScalar(const ASQL: string): Variant;
    procedure StartTransaction;
    procedure Commit;
    procedure Rollback;
    procedure Interrupt;
    procedure CheckConnected;
    // ---- Parquet export / import (uses DuckDB's built-in COPY / read_parquet) ----
    // ACompression: 'zstd' (default), 'snappy', 'gzip', 'lz4', 'uncompressed'
    procedure SaveTableToParquet(const ATableName, AFileName: string;
      const ACompression: string = 'zstd');
    procedure SaveQueryToParquet(const ASQL, AFileName: string;
      const ACompression: string = 'zstd');
    // AReplace=True: CREATE OR REPLACE TABLE ... ; False: INSERT INTO existing table
    procedure LoadTableFromParquet(const ATableName, AFileName: string;
      AReplace: Boolean = True);
    // Writes every table of the database as <ADirectory>\<table>.parquet (+ schema.sql/load.sql)
    procedure SaveDatabaseToParquet(const ADirectory: string);
    procedure LoadDatabaseFromParquet(const ADirectory: string);
    property Handle: duckdb_connection read FConn;
    property DBHandle: duckdb_database read FDB;
    property Version: string read GetVersion;
  published
    // '' or ':memory:' = anonymous in-memory db: data is lost the moment the
    // last connection using it closes. ':memory:NAME' = named in-memory db:
    // shared by every connection that opens the same NAME, AND the data is
    // kept alive in this process even while no connection is open on it -
    // call DuckDBReleaseNamedMemoryDB(NAME) to actually free it.
    property Database: string read FDatabase write FDatabase;
    property LibraryPath: string read FLibraryPath write FLibraryPath;
    property Options: TStrings read FOptions write SetOptions;  // e.g. threads=4, memory_limit=2GB
    property ReadOnly: Boolean read FReadOnly write FReadOnly default False;
    // When set (to another TDuckDBConnection that will be/is Open), this
    // connection does not open its own database: it attaches a brand-new
    // duckdb_connection cursor to ShareWith's duckdb_database, so both
    // instances read/write the very same data (handy for a shared :memory:
    // database, or several independent cursors onto one file database).
    // Database/Options/ReadOnly are then ignored - the shared database's
    // settings apply. ShareWith must already be Open (or opened first).
    property ShareWith: TDuckDBConnection read FShareWith write SetShareWith;
    property Connected: Boolean read GetConnected write SetConnected default False;
    property BeforeConnect: TNotifyEvent read FBeforeConnect write FBeforeConnect;
    property AfterConnect: TNotifyEvent read FAfterConnect write FAfterConnect;
    property AfterDisconnect: TNotifyEvent read FAfterDisconnect write FAfterDisconnect;
  end;

  TDuckDBQuery = class(TFDMemTable)
  private
    FConnection: TDuckDBConnection;
    FSQL: TStrings;
    FParams: TFDParams;
    FMaxRows: Int64;
    FRes: duckdb_result;
    FHasRes: Boolean;
    FCols: TArray<Integer>;      // per column: DType, PhysType, Scale (3 ints)
    procedure FreeResult;
    procedure DefineFields;
    procedure FillRows;
    procedure SetConnection(const Value: TDuckDBConnection);
    procedure SetSQL(const Value: TStrings);
    procedure SQLChanged(Sender: TObject);
    function ParamValues: TArray<Variant>;
  protected
    procedure Notification(AComponent: TComponent; Operation: TOperation); override;
    procedure DoBeforeOpen; override;
    procedure DoAfterOpen; override;
  public
    constructor Create(AOwner: TComponent); override;
    destructor Destroy; override;
    procedure ExecSQL;
    function ParamByName(const AName: string): TFDParam;
  published
    property Connection: TDuckDBConnection read FConnection write SetConnection;
    property SQL: TStrings read FSQL write SetSQL;
    property Params: TFDParams read FParams;
    property MaxRows: Int64 read FMaxRows write FMaxRows default 0;   // 0 = unlimited
  end;

  TDuckDBCommand = class(TComponent)
  private
    FConnection: TDuckDBConnection;
    FSQL: TStrings;
    FRowsAffected: Int64;
    procedure SetSQL(const Value: TStrings);
  protected
    procedure Notification(AComponent: TComponent; Operation: TOperation); override;
  public
    constructor Create(AOwner: TComponent); override;
    destructor Destroy; override;
    procedure Execute; overload;
    procedure Execute(const AParams: array of Variant); overload;
    property RowsAffected: Int64 read FRowsAffected;
  published
    property Connection: TDuckDBConnection read FConnection write FConnection;
    property SQL: TStrings read FSQL write SetSQL;
  end;

  TDuckDBAppender = class;

  { Lightweight field-by-name proxy for TDuckDBAppender, so a row can be built
    the same way as with a TDataSet:
      DuckAppender.Append;
      DuckAppender.FieldByName('aaa').AsInteger := 0;
      DuckAppender.FieldByName('bbb').AsString  := 'hello';
      DuckAppender.Post;
    Values are buffered in memory and only sent to DuckDB (via AppendValue/EndRow)
    when Post is called. }
  TDuckDBAppenderField = class
  private
    FOwner: TDuckDBAppender;
    FIndex: Integer;
    function GetValue: Variant;
    procedure SetValue(const Value: Variant);
    function GetAsString: string;
    procedure SetAsString(const Value: string);
    function GetAsInteger: Integer;
    procedure SetAsInteger(const Value: Integer);
    function GetAsLargeInt: Int64;
    procedure SetAsLargeInt(const Value: Int64);
    function GetAsFloat: Double;
    procedure SetAsFloat(const Value: Double);
    function GetAsBoolean: Boolean;
    procedure SetAsBoolean(const Value: Boolean);
    function GetAsDateTime: TDateTime;
    procedure SetAsDateTime(const Value: TDateTime);
    function GetIsNull: Boolean;
  public
    constructor Create(AOwner: TDuckDBAppender; AIndex: Integer);
    procedure Clear;   // set to NULL
    property IsNull: Boolean read GetIsNull;
    property Value: Variant read GetValue write SetValue;
    property AsVariant: Variant read GetValue write SetValue;
    property AsString: string read GetAsString write SetAsString;
    property AsInteger: Integer read GetAsInteger write SetAsInteger;
    property AsLargeInt: Int64 read GetAsLargeInt write SetAsLargeInt;
    property AsFloat: Double read GetAsFloat write SetAsFloat;
    property AsBoolean: Boolean read GetAsBoolean write SetAsBoolean;
    property AsDateTime: TDateTime read GetAsDateTime write SetAsDateTime;
  end;

  TDuckDBAppender = class(TComponent)
  private
    FConnection: TDuckDBConnection;
    FApp: duckdb_appender;
    FSchema, FTableName: string;
    FColumns: TStringList;           // cached column names, in table order
    FRowValues: TArray<Variant>;     // buffered values for the row being built
    FFields: TArray<TDuckDBAppenderField>;  // cached field proxies, parallel to FColumns
    FRowActive: Boolean;
    procedure Check(S: duckdb_state);
    procedure LoadColumns;
    function GetFieldCount: Integer;
    function GetFieldValue(AIndex: Integer): Variant;
    procedure SetFieldValue(AIndex: Integer; const Value: Variant);
    function IndexOfField(const AName: string): Integer;
  protected
    procedure Notification(AComponent: TComponent; Operation: TOperation); override;
  public
    destructor Destroy; override;
    procedure Open;
    procedure Close;
    function Active: Boolean;
    procedure AppendRow(const AValues: array of Variant);
    procedure AppendValue(const V: Variant);
    procedure EndRow;
    procedure Flush;
    // DataSet-like row building:
    //   Appender.Append;
    //   Appender.FieldByName('aaa').AsInteger := 0;
    //   Appender.Post;
    procedure Append;
    function FieldByName(const AName: string): TDuckDBAppenderField;
    function FindField(const AName: string): TDuckDBAppenderField;
    procedure Post;
    procedure Cancel;
    property FieldCount: Integer read GetFieldCount;
  published
    property Connection: TDuckDBConnection read FConnection write FConnection;
    property Schema: string read FSchema write FSchema;
    property TableName: string read FTableName write FTableName;
  end;

{ True for '' is NOT included here: only strings that start with ':memory:'
  (case-insensitive), i.e. ':memory:' itself or ':memory:NAME'. }
function IsMemoryDatabase(const ADatabase: string): Boolean;
{ '' for ':memory:' (anonymous) or anything not starting with ':memory:';
  the NAME part for ':memory:NAME'. }
function NamedMemoryKey(const ADatabase: string): string;

{ A ":memory:NAME" database is kept alive in this process for as long as the
  app is running, even while zero TDuckDBConnection instances reference it -
  unlike a plain ":memory:" (anonymous) database, which disappears the moment
  its last connection closes. Call this to explicitly drop a named database
  and free its memory once you are done with it (no-op if NAME is not open,
  or still in use by a live connection - Close those first). }
procedure DuckDBReleaseNamedMemoryDB(const AName: string);
{ Drops every named in-memory database currently held, freeing their memory.
  Connections still pointing at one of them become unusable until reopened. }
procedure DuckDBReleaseAllNamedMemoryDBs;

implementation

uses System.Math, System.DateUtils, System.Generics.Collections, System.SyncObjs;

const QuoteChars = [#39, '"'];
const MemoryPrefix = ':memory:';

function U8(const S: string): UTF8String; inline; begin Result := UTF8Encode(S); end;
function FromU8(P: PAnsiChar): string; begin Result := UTF8ToString(RawByteString(P)); end;

function IsMemoryDatabase(const ADatabase: string): Boolean;
begin
  Result := (ADatabase = MemoryPrefix) or
    (Length(ADatabase) > Length(MemoryPrefix)) and
    SameText(Copy(ADatabase, 1, Length(MemoryPrefix)), MemoryPrefix);
end;

function NamedMemoryKey(const ADatabase: string): string;
begin
  if (Length(ADatabase) > Length(MemoryPrefix)) and
     SameText(Copy(ADatabase, 1, Length(MemoryPrefix)), MemoryPrefix) then
    Result := Copy(ADatabase, Length(MemoryPrefix) + 1, MaxInt)
  else
    Result := '';
end;

{ Process-wide registry of named in-memory databases (":memory:NAME"), so any
  two TDuckDBConnection instances using the same NAME - anywhere in the app,
  with no reference to each other - share the same data, the way
  duckdb.connect(':memory:NAME') does for the Python/CLI clients. DuckDB's C
  API has no such concept itself: it is emulated here by keeping one real
  anonymous in-memory duckdb_database per NAME alive for as long as at least
  one connection references it. }
var
  NamedMemoryDBs: TDictionary<string, TDuckDBSharedDB>;
  NamedMemoryLock: TCriticalSection;

{ Scan SQL for :name placeholders (outside quotes, skipping :: casts).
  Returns SQL with ? placeholders; fills Names in order of appearance. }
function ScanSQL(const ASQL: string; Names: TStrings): string;
var I, J: Integer; InStr: Char;
begin
  Result := ''; I := 1; InStr := #0;
  while I <= Length(ASQL) do
  begin
    if InStr <> #0 then
    begin
      if ASQL[I] = InStr then InStr := #0;
      Result := Result + ASQL[I];
    end
    else if CharInSet(ASQL[I], QuoteChars) then
    begin
      InStr := ASQL[I]; Result := Result + ASQL[I];
    end
    else if (ASQL[I] = ':') and (I < Length(ASQL)) and ((I = 1) or (ASQL[I-1] <> ':'))
            and CharInSet(ASQL[I+1], ['A'..'Z','a'..'z','_']) then
    begin
      J := I + 1;
      while (J <= Length(ASQL)) and CharInSet(ASQL[J], ['A'..'Z','a'..'z','0'..'9','_']) do Inc(J);
      if Names <> nil then Names.Add(Copy(ASQL, I + 1, J - I - 1));
      Result := Result + '?'; I := J - 1;
    end
    else
    begin
      if (ASQL[I] = '?') and (Names <> nil) then Names.Add('P' + IntToStr(Names.Count + 1));
      Result := Result + ASQL[I];
    end;
    Inc(I);
  end;
end;

procedure BindVariant(Stmt: duckdb_prepared_statement; Idx: idx_t; const V: Variant);
var S: UTF8String; R: duckdb_state;
begin
  case VarType(V) and varTypeMask of
    varEmpty, varNull: R := duckdb_bind_null(Stmt, Idx);
    varBoolean: R := duckdb_bind_boolean(Stmt, Idx, Boolean(V));
    varShortInt, varByte, varSmallint, varWord, varInteger, varLongWord, varInt64, varUInt64:
      R := duckdb_bind_int64(Stmt, Idx, V);
    varSingle, varDouble, varCurrency: R := duckdb_bind_double(Stmt, Idx, V);
    varDate:
      begin
        S := U8(FormatDateTime('yyyy-mm-dd hh:nn:ss.zzz', VarToDateTime(V)));
        R := duckdb_bind_varchar(Stmt, Idx, PAnsiChar(S));
      end;
  else
    S := U8(VarToStr(V)); R := duckdb_bind_varchar(Stmt, Idx, PAnsiChar(S));
  end;
  if R <> DuckDBSuccess then raise EDuckDBError.CreateFmt('Cannot bind parameter %d', [Idx]);
end;

procedure RunPrepared(Conn: duckdb_connection; const ASQL: string; const AParams: array of Variant;
  out Res: duckdb_result);
var Stmt: duckdb_prepared_statement; S: UTF8String; I: Integer; Err: string;
begin
  S := U8(ASQL);
  if duckdb_prepare(Conn, PAnsiChar(S), Stmt) <> DuckDBSuccess then
  begin
    Err := FromU8(duckdb_prepare_error(Stmt)); duckdb_destroy_prepare(Stmt);
    raise EDuckDBError.Create(Err);
  end;
  try
    for I := 0 to High(AParams) do BindVariant(Stmt, I + 1, AParams[I]);
    if duckdb_execute_prepared(Stmt, Res) <> DuckDBSuccess then
    begin
      Err := FromU8(duckdb_result_error(Res)); duckdb_destroy_result(Res);
      raise EDuckDBError.Create(Err);
    end;
  finally
    duckdb_destroy_prepare(Stmt);
  end;
end;

{ ---------------- TDuckDBConnection ---------------- }

constructor TDuckDBSharedDB.Create(ADB: duckdb_database; const AKey: string);
begin
  inherited Create;
  DB := ADB;
  RefCount := 1;
  NamedKey := AKey;
end;

constructor TDuckDBConnection.Create(AOwner: TComponent);
begin
  inherited;
  FOptions := TStringList.Create;
end;

destructor TDuckDBConnection.Destroy;
begin
  Close;
  FOptions.Free;
  if FShareWith <> nil then FShareWith.RemoveFreeNotification(Self);
  inherited;
end;

procedure TDuckDBConnection.Notification(AComponent: TComponent; Operation: TOperation);
begin
  inherited;
  if (Operation = opRemove) and (AComponent = FShareWith) then
  begin
    Close;             // the connection we were sharing with is going away
    FShareWith := nil;
  end;
end;

procedure TDuckDBConnection.Loaded;
begin
  inherited;
  if FStreamedConnected and not (csDesigning in ComponentState) then Open;
end;

function TDuckDBConnection.GetConnected: Boolean; begin Result := FConn <> nil; end;

procedure TDuckDBConnection.SetConnected(const Value: Boolean);
begin
  if csReading in ComponentState then FStreamedConnected := Value
  else if Value then Open else Close;
end;

procedure TDuckDBConnection.SetOptions(const Value: TStrings); begin FOptions.Assign(Value); end;

procedure TDuckDBConnection.SetShareWith(const Value: TDuckDBConnection);
begin
  if Connected then raise EDuckDBError.Create('Cannot change ShareWith while connected - Close first');
  if FShareWith <> nil then FShareWith.RemoveFreeNotification(Self);
  FShareWith := Value;
  if FShareWith <> nil then FShareWith.FreeNotification(Self);
end;

function TDuckDBConnection.GetVersion: string;
begin
  DuckDBLoadLibrary(FLibraryPath);
  Result := string(AnsiString(duckdb_library_version));
end;

procedure TDuckDBConnection.Open;
var Cfg: duckdb_config; Err: PAnsiChar; Path, N, V: UTF8String; I: Integer; Msg: string;
    Key: string;
begin
  if Connected then Exit;
  if Assigned(FBeforeConnect) then FBeforeConnect(Self);
  DuckDBLoadLibrary(FLibraryPath);

  if FShareWith <> nil then
  begin
    // Attach a brand-new cursor to the already-open shared database -
    // Database/Options/ReadOnly are not used in this mode.
    FShareWith.CheckConnected;
    FShared := FShareWith.FShared;
    Inc(FShared.RefCount);
    FDB := FShared.DB;
    if duckdb_connect(FDB, FConn) <> DuckDBSuccess then
    begin
      Dec(FShared.RefCount);
      FShared := nil; FDB := nil; FConn := nil;
      raise EDuckDBError.Create('Cannot connect to shared database');
    end;
    if Assigned(FAfterConnect) then FAfterConnect(Self);
    Exit;
  end;

  Key := NamedMemoryKey(FDatabase);   // '' unless Database = ':memory:NAME'
  if Key <> '' then
  begin
    NamedMemoryLock.Enter;
    try
      if NamedMemoryDBs.TryGetValue(Key, FShared) then
      begin
        // Another connection already opened ':memory:NAME' - just add a cursor to it.
        Inc(FShared.RefCount);
        FDB := FShared.DB;
        if duckdb_connect(FDB, FConn) <> DuckDBSuccess then
        begin
          Dec(FShared.RefCount);
          FShared := nil; FDB := nil; FConn := nil;
          raise EDuckDBError.Create('Cannot connect to named in-memory database "' + Key + '"');
        end;
        FNamedKey := Key;
        if Assigned(FAfterConnect) then FAfterConnect(Self);
        Exit;
      end;
      // First connection to use this NAME: fall through to open a real
      // anonymous in-memory database below, then register it under Key
      // (still inside the lock, so a racing Open elsewhere cannot miss it).
    finally
      NamedMemoryLock.Leave;
    end;
  end;

  if duckdb_create_config(Cfg) <> DuckDBSuccess then raise EDuckDBError.Create('Cannot create DuckDB config');
  try
    if FReadOnly then duckdb_set_config(Cfg, 'access_mode', 'READ_ONLY');
    for I := 0 to FOptions.Count - 1 do
      if FOptions.Names[I] <> '' then
      begin
        N := U8(Trim(FOptions.Names[I])); V := U8(Trim(FOptions.ValueFromIndex[I]));
        if duckdb_set_config(Cfg, PAnsiChar(N), PAnsiChar(V)) <> DuckDBSuccess then
          raise EDuckDBError.CreateFmt('Invalid DuckDB option: %s', [FOptions[I]]);
      end;
    // DuckDB's C API has no built-in notion of a "named" in-memory database -
    // '' and ':memory:' and ':memory:NAME' are all equivalent to it: an
    // anonymous in-memory database. Key (above) / NamedMemoryDBs is what
    // actually makes same-named connections share one such database.
    if (FDatabase = '') or IsMemoryDatabase(FDatabase) then Path := '' else Path := U8(FDatabase);
    Err := nil;
    if duckdb_open_ext(PAnsiChar(Path), FDB, Cfg, Err) <> DuckDBSuccess then
    begin
      Msg := FromU8(Err); if Err <> nil then duckdb_free(Err);
      FDB := nil;
      raise EDuckDBError.Create('Cannot open database: ' + Msg);
    end;
  finally
    duckdb_destroy_config(Cfg);
  end;
  if duckdb_connect(FDB, FConn) <> DuckDBSuccess then
  begin
    duckdb_close(FDB); FDB := nil; FConn := nil;
    raise EDuckDBError.Create('Cannot connect to database');
  end;
  FShared := TDuckDBSharedDB.Create(FDB, Key);   // this instance owns the database handle
  if Key <> '' then
  begin
    FNamedKey := Key;
    NamedMemoryLock.Enter;
    try
      NamedMemoryDBs.Add(Key, FShared);
    finally
      NamedMemoryLock.Leave;
    end;
  end;
  if Assigned(FAfterConnect) then FAfterConnect(Self);
end;

procedure TDuckDBConnection.Close;
var WasOpen: Boolean;
begin
  WasOpen := FConn <> nil;
  if FConn <> nil then duckdb_disconnect(FConn);
  if FShared <> nil then
  begin
    if FNamedKey <> '' then
    begin
      // Named in-memory databases are intentionally NOT reference-counted to
      // death: they stay registered (and their data stays alive) even once
      // every connection using NAME has closed, so a later Open with the
      // same NAME finds the data again. Call DuckDBReleaseNamedMemoryDB to
      // actually drop one. Here we only drop our own cursor's share of it.
      NamedMemoryLock.Enter;
      try
        if FShared.RefCount > 0 then Dec(FShared.RefCount);
      finally
        NamedMemoryLock.Leave;
      end;
    end
    else
    begin
      Dec(FShared.RefCount);
      if FShared.RefCount <= 0 then
      begin
        duckdb_close(FShared.DB);
        FShared.Free;
      end;
    end;
    FShared := nil;
  end
  else if FDB <> nil then
    duckdb_close(FDB);    // pre-sharing codepath safety net, should not normally be hit
  FConn := nil; FDB := nil; FNamedKey := '';
  if WasOpen and Assigned(FAfterDisconnect) and not (csDestroying in ComponentState) then
    FAfterDisconnect(Self);
end;

procedure DuckDBReleaseNamedMemoryDB(const AName: string);
var Shared: TDuckDBSharedDB;
begin
  NamedMemoryLock.Enter;
  try
    if NamedMemoryDBs.TryGetValue(AName, Shared) then
    begin
      if Shared.RefCount > 0 then
        raise EDuckDBError.CreateFmt(
          'Cannot release named in-memory database "%s": %d connection(s) still open',
          [AName, Shared.RefCount]);
      NamedMemoryDBs.Remove(AName);
      duckdb_close(Shared.DB);
      Shared.Free;
    end;
  finally
    NamedMemoryLock.Leave;
  end;
end;

procedure DuckDBReleaseAllNamedMemoryDBs;
var Items: TArray<TPair<string, TDuckDBSharedDB>>;
    I: Integer;
begin
  NamedMemoryLock.Enter;
  try
    Items := NamedMemoryDBs.ToArray;
    for I := 0 to High(Items) do
    begin
      duckdb_close(Items[I].Value.DB);
      Items[I].Value.Free;
    end;
    NamedMemoryDBs.Clear;
  finally
    NamedMemoryLock.Leave;
  end;
end;

procedure TDuckDBConnection.CheckConnected;
begin
  if not Connected then raise EDuckDBError.Create('DuckDB connection is not open');
end;

function TDuckDBConnection.ExecSQL(const ASQL: string): Int64;
var Res: duckdb_result; S: UTF8String; Err: string;
begin
  CheckConnected;
  S := U8(ASQL);
  if duckdb_query(FConn, PAnsiChar(S), Res) <> DuckDBSuccess then
  begin
    Err := FromU8(duckdb_result_error(Res)); duckdb_destroy_result(Res);
    raise EDuckDBError.Create(Err);
  end;
  Result := duckdb_rows_changed(Res);
  duckdb_destroy_result(Res);
end;

function TDuckDBConnection.ExecSQL(const ASQL: string; const AParams: array of Variant): Int64;
var Res: duckdb_result;
begin
  CheckConnected;
  RunPrepared(FConn, ScanSQL(ASQL, nil), AParams, Res);
  Result := duckdb_rows_changed(Res);
  duckdb_destroy_result(Res);
end;

function TDuckDBConnection.ExecScalar(const ASQL: string): Variant;
var Q: TDuckDBQuery;
begin
  Q := TDuckDBQuery.Create(nil);
  try
    Q.Connection := Self; Q.SQL.Text := ASQL; Q.MaxRows := 1; Q.Open;
    if Q.IsEmpty or (Q.FieldCount = 0) then Result := Null else Result := Q.Fields[0].Value;
  finally
    Q.Free;
  end;
end;

procedure TDuckDBConnection.StartTransaction; begin ExecSQL('BEGIN TRANSACTION'); end;
procedure TDuckDBConnection.Commit; begin ExecSQL('COMMIT'); end;
procedure TDuckDBConnection.Rollback; begin ExecSQL('ROLLBACK'); end;
procedure TDuckDBConnection.Interrupt; begin if Connected then duckdb_interrupt(FConn); end;

{ ---- Parquet helpers ---- }

function SQLLiteral(const S: string): string;
begin
  Result := '''' + StringReplace(S, '''', '''''', [rfReplaceAll]) + '''';
end;

{ Quote a possibly schema-qualified identifier: sch.tbl -> "sch"."tbl" }
function SQLIdent(const S: string): string;
var Parts: TArray<string>; I: Integer;
begin
  Parts := S.Split(['.']);
  Result := '';
  for I := 0 to High(Parts) do
  begin
    if I > 0 then Result := Result + '.';
    Result := Result + '"' + StringReplace(Parts[I], '"', '""', [rfReplaceAll]) + '"';
  end;
end;

function StripSemicolon(const S: string): string;
begin
  Result := Trim(S);
  while (Result <> '') and (Result[Length(Result)] = ';') do
    Result := Trim(Copy(Result, 1, Length(Result) - 1));
end;

procedure TDuckDBConnection.SaveQueryToParquet(const ASQL, AFileName, ACompression: string);
var Comp: string;
begin
  CheckConnected;
  Comp := ACompression; if Comp = '' then Comp := 'zstd';
  ExecSQL('COPY (' + StripSemicolon(ASQL) + ') TO ' + SQLLiteral(AFileName) +
          ' (FORMAT PARQUET, COMPRESSION ' + SQLLiteral(Comp) + ')');
end;

procedure TDuckDBConnection.SaveTableToParquet(const ATableName, AFileName, ACompression: string);
begin
  SaveQueryToParquet('SELECT * FROM ' + SQLIdent(ATableName), AFileName, ACompression);
end;

procedure TDuckDBConnection.LoadTableFromParquet(const ATableName, AFileName: string; AReplace: Boolean);
begin
  CheckConnected;
  if AReplace then
    ExecSQL('CREATE OR REPLACE TABLE ' + SQLIdent(ATableName) +
            ' AS SELECT * FROM read_parquet(' + SQLLiteral(AFileName) + ')')
  else
    ExecSQL('INSERT INTO ' + SQLIdent(ATableName) +
            ' SELECT * FROM read_parquet(' + SQLLiteral(AFileName) + ')');
end;

procedure TDuckDBConnection.SaveDatabaseToParquet(const ADirectory: string);
begin
  CheckConnected;
  ExecSQL('EXPORT DATABASE ' + SQLLiteral(ADirectory) + ' (FORMAT PARQUET)');
end;

procedure TDuckDBConnection.LoadDatabaseFromParquet(const ADirectory: string);
begin
  CheckConnected;
  ExecSQL('IMPORT DATABASE ' + SQLLiteral(ADirectory));
end;

{ ---------------- TDuckDBQuery ---------------- }

constructor TDuckDBQuery.Create(AOwner: TComponent);
begin
  inherited;
  FSQL := TStringList.Create;
  TStringList(FSQL).OnChange := SQLChanged;
  FParams := TFDParams.Create;
end;

destructor TDuckDBQuery.Destroy;
begin
  FreeResult;
  FParams.Free; FSQL.Free;
  inherited;
end;

procedure TDuckDBQuery.SetSQL(const Value: TStrings); begin FSQL.Assign(Value); end;

procedure TDuckDBQuery.SQLChanged(Sender: TObject);
var Names: TStringList; Old: TFDParams; I: Integer; P: TFDParam;
begin
  Names := TStringList.Create; Old := TFDParams.Create;
  try
    Old.Assign(FParams); FParams.Clear;
    ScanSQL(FSQL.Text, Names);
    for I := 0 to Names.Count - 1 do
    begin
      P := FParams.Add; P.Name := Names[I];
      if Old.FindParam(Names[I]) <> nil then P.Value := Old.FindParam(Names[I]).Value;
    end;
  finally
    Old.Free; Names.Free;
  end;
end;

function TDuckDBQuery.ParamByName(const AName: string): TFDParam;
var I: Integer;
begin
  Result := FParams.ParamByName(AName);
  // same name used multiple times -> keep all occurrences in sync
  for I := 0 to FParams.Count - 1 do
    if (FParams[I] <> Result) and SameText(FParams[I].Name, AName) then FParams[I].Value := Result.Value;
end;

function TDuckDBQuery.ParamValues: TArray<Variant>;
var I, J: Integer;
begin
  SetLength(Result, FParams.Count);
  for I := 0 to FParams.Count - 1 do
  begin
    Result[I] := FParams[I].Value;
    if VarIsEmpty(Result[I]) or VarIsNull(Result[I]) then       // duplicate names share value
      for J := 0 to I - 1 do
        if SameText(FParams[J].Name, FParams[I].Name) then Result[I] := FParams[J].Value;
  end;
end;

procedure TDuckDBQuery.SetConnection(const Value: TDuckDBConnection);
begin
  if FConnection <> nil then FConnection.RemoveFreeNotification(Self);
  FConnection := Value;
  if FConnection <> nil then FConnection.FreeNotification(Self);
end;

procedure TDuckDBQuery.Notification(AComponent: TComponent; Operation: TOperation);
begin
  inherited;
  if (Operation = opRemove) and (AComponent = FConnection) then FConnection := nil;
end;

procedure TDuckDBQuery.FreeResult;
begin
  if FHasRes then
  begin
    duckdb_destroy_result(FRes);
    FHasRes := False;
  end;
end;

{ Open sequence (no recursion):
  DoBeforeOpen -> run query, build FieldDefs
  (FireDAC opens the mem table from FieldDefs)
  DoAfterOpen  -> copy rows from DuckDB chunks, free result }
procedure TDuckDBQuery.DoBeforeOpen;
begin
  if FConnection = nil then raise EDuckDBError.Create('Connection not assigned');
  if (csDesigning in ComponentState) and not FConnection.Connected then FConnection.Open;
  FConnection.CheckConnected;
  FreeResult;
  RunPrepared(FConnection.Handle, ScanSQL(FSQL.Text, nil), ParamValues, FRes);
  FHasRes := True;
  try
    DefineFields;
  except
    FreeResult;
    raise;
  end;
  inherited;
end;

procedure TDuckDBQuery.DoAfterOpen;
begin
  try
    if FHasRes then FillRows;
  finally
    FreeResult;
  end;
  inherited;
end;

procedure TDuckDBQuery.DefineFields;
var C, ColCnt: Integer; LT: duckdb_logical_type; FName: string; DT: duckdb_type;
begin
  ColCnt := duckdb_column_count(FRes);
  Fields.Clear;
  FieldDefs.Clear;
  SetLength(FCols, ColCnt * 3);
  for C := 0 to ColCnt - 1 do
  begin
    FName := FromU8(duckdb_column_name(FRes, C));
    if FName = '' then FName := 'Column' + IntToStr(C + 1);
    if FieldDefs.IndexOf(FName) >= 0 then FName := FName + '_' + IntToStr(C + 1);
    DT := duckdb_column_type(FRes, C);
    FCols[C*3] := DT; FCols[C*3+1] := DT; FCols[C*3+2] := 0;
    case DT of
      DUCKDB_TYPE_BOOLEAN: FieldDefs.Add(FName, ftBoolean);
      DUCKDB_TYPE_TINYINT, DUCKDB_TYPE_SMALLINT, DUCKDB_TYPE_UTINYINT: FieldDefs.Add(FName, ftSmallint);
      DUCKDB_TYPE_INTEGER, DUCKDB_TYPE_USMALLINT: FieldDefs.Add(FName, ftInteger);
      DUCKDB_TYPE_BIGINT, DUCKDB_TYPE_UINTEGER, DUCKDB_TYPE_UBIGINT: FieldDefs.Add(FName, ftLargeint);
      DUCKDB_TYPE_FLOAT, DUCKDB_TYPE_DOUBLE, DUCKDB_TYPE_HUGEINT: FieldDefs.Add(FName, ftFloat);
      DUCKDB_TYPE_DATE: FieldDefs.Add(FName, ftDate);
      DUCKDB_TYPE_TIME: FieldDefs.Add(FName, ftTime);
      DUCKDB_TYPE_TIMESTAMP, DUCKDB_TYPE_TIMESTAMP_TZ, DUCKDB_TYPE_TIMESTAMP_S,
      DUCKDB_TYPE_TIMESTAMP_MS, DUCKDB_TYPE_TIMESTAMP_NS: FieldDefs.Add(FName, ftDateTime);
      DUCKDB_TYPE_VARCHAR: FieldDefs.Add(FName, ftWideMemo);
      DUCKDB_TYPE_BLOB: FieldDefs.Add(FName, ftBlob);
      DUCKDB_TYPE_DECIMAL:
        begin
          LT := duckdb_column_logical_type(FRes, C);
          FCols[C*3+2] := duckdb_decimal_scale(LT);
          FCols[C*3+1] := duckdb_decimal_internal_type(LT);
          duckdb_destroy_logical_type(LT);
          FieldDefs.Add(FName, ftFloat);
        end;
    else
      FieldDefs.Add(FName, ftWideString, 64);  // unsupported here: use CAST(x AS VARCHAR)
      FCols[C*3] := -1;
    end;
  end;
end;

const Two64 = 18446744073709551616.0;

procedure TDuckDBQuery.FillRows;
var
  ColCnt, C, R, N: Integer;
  Chunk: duckdb_data_chunk; Vec: duckdb_vector; Data: PByte; Valid: PUInt64Arr;
  Total: Int64; F: TField; Div10: Double; Hi: duckdb_hugeint; Raw: UTF8String; Bytes: TBytes;
  Done: Boolean; SaveReadOnly: Boolean;

  function IsValid(Row: Integer): Boolean;
  begin
    Result := (Valid = nil) or
      (((PUInt64(PByte(Valid) + (Row shr 6) * 8)^ shr (Row and 63)) and 1) = 1);
  end;

begin
  ColCnt := Length(FCols) div 3;
  SaveReadOnly := UpdateOptions.ReadOnly;
  UpdateOptions.ReadOnly := False;
  BeginBatch;
  DisableControls;
  try
    Total := 0; Done := False;
    while not Done do
    begin
      Chunk := duckdb_fetch_chunk(FRes);
      if Chunk = nil then Break;
      try
        N := duckdb_data_chunk_get_size(Chunk);
        if N = 0 then Break;
        for R := 0 to N - 1 do
        begin
          if (FMaxRows > 0) and (Total >= FMaxRows) then begin Done := True; Break; end;
          Append;
          for C := 0 to ColCnt - 1 do
          begin
            Vec := duckdb_data_chunk_get_vector(Chunk, C);
            Data := duckdb_vector_get_data(Vec);
            Valid := duckdb_vector_get_validity(Vec);
            F := Fields[C];
            if not IsValid(R) then begin F.Clear; Continue; end;
            case FCols[C*3] of
              DUCKDB_TYPE_BOOLEAN:   F.AsBoolean := PByte(Data + R)^ <> 0;
              DUCKDB_TYPE_TINYINT:   F.AsInteger := PShortInt(Data + R)^;
              DUCKDB_TYPE_UTINYINT:  F.AsInteger := PByte(Data + R)^;
              DUCKDB_TYPE_SMALLINT:  F.AsInteger := PSmallInt(Data + R * 2)^;
              DUCKDB_TYPE_USMALLINT: F.AsInteger := PWord(Data + R * 2)^;
              DUCKDB_TYPE_INTEGER:   F.AsInteger := PInteger(Data + R * 4)^;
              DUCKDB_TYPE_UINTEGER:  F.AsLargeInt := PCardinal(Data + R * 4)^;
              DUCKDB_TYPE_BIGINT:    F.AsLargeInt := PInt64(Data + R * 8)^;
              DUCKDB_TYPE_UBIGINT:   F.AsLargeInt := Int64(PUInt64(Data + R * 8)^);
              DUCKDB_TYPE_FLOAT:     F.AsFloat := PSingle(Data + R * 4)^;
              DUCKDB_TYPE_DOUBLE:    F.AsFloat := PDouble(Data + R * 8)^;
              DUCKDB_TYPE_HUGEINT:
                begin
                  Move((Data + R * 16)^, Hi, 16);
                  F.AsFloat := Hi.Upper * Two64 + Hi.Lower;
                end;
              DUCKDB_TYPE_DATE: F.AsDateTime := UnixDateDelta + PInteger(Data + R * 4)^;
              DUCKDB_TYPE_TIME: F.AsDateTime := PInt64(Data + R * 8)^ / (MSecsPerDay * 1000.0);
              DUCKDB_TYPE_TIMESTAMP, DUCKDB_TYPE_TIMESTAMP_TZ:
                F.AsDateTime := UnixDateDelta + PInt64(Data + R * 8)^ / (MSecsPerDay * 1000.0);
              DUCKDB_TYPE_TIMESTAMP_S:  F.AsDateTime := UnixDateDelta + PInt64(Data + R * 8)^ / SecsPerDay;
              DUCKDB_TYPE_TIMESTAMP_MS: F.AsDateTime := UnixDateDelta + PInt64(Data + R * 8)^ / MSecsPerDay;
              DUCKDB_TYPE_TIMESTAMP_NS: F.AsDateTime := UnixDateDelta + PInt64(Data + R * 8)^ / (MSecsPerDay * 1000000.0);
              DUCKDB_TYPE_VARCHAR:
                F.AsWideString := UTF8ToString(DuckStr(pduckdb_string_t(Data + R * 16)));
              DUCKDB_TYPE_BLOB:
                begin
                  Raw := DuckStr(pduckdb_string_t(Data + R * 16));
                  SetLength(Bytes, Length(Raw));
                  if Length(Raw) > 0 then Move(Raw[1], Bytes[0], Length(Raw));
                  TBlobField(F).AsBytes := Bytes;
                end;
              DUCKDB_TYPE_DECIMAL:
                begin
                  Div10 := Power(10, FCols[C*3+2]);
                  case FCols[C*3+1] of
                    DUCKDB_TYPE_SMALLINT: F.AsFloat := PSmallInt(Data + R * 2)^ / Div10;
                    DUCKDB_TYPE_INTEGER:  F.AsFloat := PInteger(Data + R * 4)^ / Div10;
                    DUCKDB_TYPE_BIGINT:   F.AsFloat := PInt64(Data + R * 8)^ / Div10;
                    DUCKDB_TYPE_HUGEINT:
                      begin
                        Move((Data + R * 16)^, Hi, 16);
                        F.AsFloat := (Hi.Upper * Two64 + Hi.Lower) / Div10;
                      end;
                  end;
                end;
            else
              F.AsString := '(unsupported type)';
            end;
          end;
          Post;
          Inc(Total);
        end;
      finally
        duckdb_destroy_data_chunk(Chunk);
      end;
    end;
    MergeChangeLog;   // rows count as original data, not pending inserts
  finally
    EndBatch;
    EnableControls;
    UpdateOptions.ReadOnly := SaveReadOnly;
  end;
  First;
end;

procedure TDuckDBQuery.ExecSQL;
begin
  if FConnection = nil then raise EDuckDBError.Create('Connection not assigned');
  FConnection.ExecSQL(FSQL.Text, ParamValues);
end;

{ ---------------- TDuckDBCommand ---------------- }

constructor TDuckDBCommand.Create(AOwner: TComponent); begin inherited; FSQL := TStringList.Create; end;
destructor TDuckDBCommand.Destroy; begin FSQL.Free; inherited; end;
procedure TDuckDBCommand.SetSQL(const Value: TStrings); begin FSQL.Assign(Value); end;

procedure TDuckDBCommand.Notification(AComponent: TComponent; Operation: TOperation);
begin
  inherited;
  if (Operation = opRemove) and (AComponent = FConnection) then FConnection := nil;
end;

procedure TDuckDBCommand.Execute;
begin
  if FConnection = nil then raise EDuckDBError.Create('Connection not assigned');
  FRowsAffected := FConnection.ExecSQL(FSQL.Text);
end;

procedure TDuckDBCommand.Execute(const AParams: array of Variant);
begin
  if FConnection = nil then raise EDuckDBError.Create('Connection not assigned');
  FRowsAffected := FConnection.ExecSQL(FSQL.Text, AParams);
end;

{ ---------------- TDuckDBAppender ---------------- }

destructor TDuckDBAppender.Destroy;
var I: Integer;
begin
  Close;
  for I := 0 to High(FFields) do FFields[I].Free;
  FColumns.Free;
  inherited;
end;

procedure TDuckDBAppender.Notification(AComponent: TComponent; Operation: TOperation);
begin
  inherited;
  if (Operation = opRemove) and (AComponent = FConnection) then begin Close; FConnection := nil; end;
end;

procedure TDuckDBAppender.Check(S: duckdb_state);
begin
  if S <> DuckDBSuccess then raise EDuckDBError.Create('Appender: ' + FromU8(duckdb_appender_error(FApp)));
end;

function TDuckDBAppender.Active: Boolean; begin Result := FApp <> nil; end;

procedure TDuckDBAppender.Open;
var S, T: UTF8String; PS: PAnsiChar; Err: string;
begin
  if Active then Exit;
  if FConnection = nil then raise EDuckDBError.Create('Connection not assigned');
  FConnection.CheckConnected;
  S := U8(FSchema); T := U8(FTableName);
  if FSchema = '' then PS := nil else PS := PAnsiChar(S);
  if duckdb_appender_create(FConnection.Handle, PS, PAnsiChar(T), FApp) <> DuckDBSuccess then
  begin
    Err := FromU8(duckdb_appender_error(FApp)); duckdb_appender_destroy(FApp); FApp := nil;
    raise EDuckDBError.Create('Cannot create appender: ' + Err);
  end;
  LoadColumns;
end;

procedure TDuckDBAppender.Close;
begin
  if FApp <> nil then begin duckdb_appender_destroy(FApp); FApp := nil; end;  // destroy also flushes
  FRowActive := False;
  SetLength(FRowValues, 0);
end;

procedure TDuckDBAppender.AppendValue(const V: Variant);
var S: UTF8String;
begin
  if not Active then Open;
  case VarType(V) and varTypeMask of
    varEmpty, varNull: Check(duckdb_append_null(FApp));
    varBoolean: Check(duckdb_append_bool(FApp, Boolean(V)));
    varShortInt, varByte, varSmallint, varWord, varInteger, varLongWord, varInt64, varUInt64:
      Check(duckdb_append_int64(FApp, V));
    varSingle, varDouble, varCurrency: Check(duckdb_append_double(FApp, V));
    varDate:
      begin
        S := U8(FormatDateTime('yyyy-mm-dd hh:nn:ss.zzz', VarToDateTime(V)));
        Check(duckdb_append_varchar(FApp, PAnsiChar(S)));
      end;
  else
    S := U8(VarToStr(V)); Check(duckdb_append_varchar(FApp, PAnsiChar(S)));
  end;
end;

procedure TDuckDBAppender.EndRow; begin Check(duckdb_appender_end_row(FApp)); end;

procedure TDuckDBAppender.AppendRow(const AValues: array of Variant);
var I: Integer;
begin
  for I := 0 to High(AValues) do AppendValue(AValues[I]);
  EndRow;
end;

procedure TDuckDBAppender.Flush; begin if Active then Check(duckdb_appender_flush(FApp)); end;

{ Query the target table's column names, in declaration order, via PRAGMA
  table_info. Used so FieldByName can map a column name to its positional
  index, since the DuckDB appender itself is purely positional. }
procedure TDuckDBAppender.LoadColumns;
var Q: TDuckDBQuery; Full: string; I: Integer;
begin
  if FColumns = nil then FColumns := TStringList.Create;
  FColumns.Clear;
  for I := 0 to High(FFields) do FFields[I].Free;
  SetLength(FFields, 0);
  if FConnection = nil then raise EDuckDBError.Create('Connection not assigned');
  if FSchema <> '' then Full := FSchema + '.' + FTableName else Full := FTableName;
  Q := TDuckDBQuery.Create(nil);
  try
    Q.Connection := FConnection;
    Q.SQL.Text := 'PRAGMA table_info(''' + StringReplace(Full, '''', '''''', [rfReplaceAll]) + ''')';
    Q.Open;
    while not Q.Eof do
    begin
      FColumns.Add(Q.FieldByName('name').AsString);
      Q.Next;
    end;
  finally
    Q.Free;
  end;
  if FColumns.Count = 0 then
    raise EDuckDBError.CreateFmt('Cannot read column list for table "%s" (does it exist?)', [Full]);
  SetLength(FFields, FColumns.Count);
  for I := 0 to FColumns.Count - 1 do FFields[I] := nil;   // created lazily by FieldByName
end;

function TDuckDBAppender.GetFieldCount: Integer;
begin
  if not Active then Open;
  Result := FColumns.Count;
end;

function TDuckDBAppender.IndexOfField(const AName: string): Integer;
begin
  if not Active then Open;
  Result := FColumns.IndexOf(AName);
  if Result < 0 then
    raise EDuckDBError.CreateFmt('Field "%s" not found in table "%s"', [AName, FTableName]);
end;

function TDuckDBAppender.GetFieldValue(AIndex: Integer): Variant;
begin
  if (AIndex < 0) or (AIndex > High(FRowValues)) then Result := Null
  else Result := FRowValues[AIndex];
end;

procedure TDuckDBAppender.SetFieldValue(AIndex: Integer; const Value: Variant);
begin
  if not FRowActive then
    raise EDuckDBError.Create('No row is active - call Append before assigning fields');
  if (AIndex < 0) or (AIndex > High(FRowValues)) then
    raise EDuckDBError.CreateFmt('Field index %d out of range', [AIndex]);
  FRowValues[AIndex] := Value;
end;

{ Begin building a new row. Field values default to NULL until assigned;
  call Post to send the row to DuckDB, or Cancel to discard it. }
procedure TDuckDBAppender.Append;
var I: Integer;
begin
  if not Active then Open;
  SetLength(FRowValues, FColumns.Count);
  for I := 0 to High(FRowValues) do FRowValues[I] := Null;
  FRowActive := True;
end;

function TDuckDBAppender.FieldByName(const AName: string): TDuckDBAppenderField;
var Idx: Integer;
begin
  Idx := IndexOfField(AName);
  if FFields[Idx] = nil then FFields[Idx] := TDuckDBAppenderField.Create(Self, Idx);
  Result := FFields[Idx];
end;

function TDuckDBAppender.FindField(const AName: string): TDuckDBAppenderField;
var Idx: Integer;
begin
  if not Active then Open;
  Idx := FColumns.IndexOf(AName);
  if Idx < 0 then Result := nil
  else
  begin
    if FFields[Idx] = nil then FFields[Idx] := TDuckDBAppenderField.Create(Self, Idx);
    Result := FFields[Idx];
  end;
end;

{ Send the buffered row (built via FieldByName assignments) to DuckDB. }
procedure TDuckDBAppender.Post;
var I: Integer;
begin
  if not FRowActive then
    raise EDuckDBError.Create('No row is active - call Append before Post');
  try
    for I := 0 to High(FRowValues) do AppendValue(FRowValues[I]);
    EndRow;
  finally
    FRowActive := False;
    SetLength(FRowValues, 0);
  end;
end;

{ Discard the row currently being built (nothing is sent to DuckDB). }
procedure TDuckDBAppender.Cancel;
begin
  FRowActive := False;
  SetLength(FRowValues, 0);
end;

{ ---------------- TDuckDBAppenderField ---------------- }

constructor TDuckDBAppenderField.Create(AOwner: TDuckDBAppender; AIndex: Integer);
begin
  inherited Create;
  FOwner := AOwner;
  FIndex := AIndex;
end;

function TDuckDBAppenderField.GetValue: Variant; begin Result := FOwner.GetFieldValue(FIndex); end;
procedure TDuckDBAppenderField.SetValue(const Value: Variant); begin FOwner.SetFieldValue(FIndex, Value); end;

function TDuckDBAppenderField.GetIsNull: Boolean;
var V: Variant;
begin
  V := GetValue;
  Result := VarIsNull(V) or VarIsEmpty(V);
end;

procedure TDuckDBAppenderField.Clear; begin SetValue(Null); end;

function TDuckDBAppenderField.GetAsString: string;
begin
  if GetIsNull then Result := '' else Result := VarToStr(GetValue);
end;
procedure TDuckDBAppenderField.SetAsString(const Value: string); begin SetValue(Value); end;

function TDuckDBAppenderField.GetAsInteger: Integer;
begin
  if GetIsNull then Result := 0 else Result := Integer(GetValue);
end;
procedure TDuckDBAppenderField.SetAsInteger(const Value: Integer); begin SetValue(Value); end;

function TDuckDBAppenderField.GetAsLargeInt: Int64;
begin
  if GetIsNull then Result := 0 else Result := Int64(GetValue);
end;
procedure TDuckDBAppenderField.SetAsLargeInt(const Value: Int64); begin SetValue(Value); end;

function TDuckDBAppenderField.GetAsFloat: Double;
begin
  if GetIsNull then Result := 0 else Result := Double(GetValue);
end;
procedure TDuckDBAppenderField.SetAsFloat(const Value: Double); begin SetValue(Value); end;

function TDuckDBAppenderField.GetAsBoolean: Boolean;
begin
  if GetIsNull then Result := False else Result := Boolean(GetValue);
end;
procedure TDuckDBAppenderField.SetAsBoolean(const Value: Boolean); begin SetValue(Value); end;

function TDuckDBAppenderField.GetAsDateTime: TDateTime;
begin
  if GetIsNull then Result := 0 else Result := VarToDateTime(GetValue);
end;
procedure TDuckDBAppenderField.SetAsDateTime(const Value: TDateTime); begin SetValue(Value); end;

initialization
  NamedMemoryDBs := TDictionary<string, TDuckDBSharedDB>.Create;
  NamedMemoryLock := TCriticalSection.Create;

finalization
  // Named in-memory databases deliberately outlive their connections, so
  // there will typically still be entries here at process exit - close
  // them properly (frees DuckDB's internal memory promptly rather than
  // relying on process teardown).
  DuckDBReleaseAllNamedMemoryDBs;
  NamedMemoryDBs.Free;
  NamedMemoryLock.Free;

end.
