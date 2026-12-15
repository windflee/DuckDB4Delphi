program DuckDBDemo;

{$APPTYPE CONSOLE}

uses
  System.SysUtils, System.Variants, Data.DB,
  DuckDB.API in '..\Source\DuckDB.API.pas',
  DuckDB.Components in '..\Source\DuckDB.Components.pas';

var
  Conn, Conn2, NamedConn1, NamedConn2: TDuckDBConnection;
  Q: TDuckDBQuery;
  App: TDuckDBAppender;
  I: Integer;
begin
  try
    Conn := TDuckDBConnection.Create(nil);
    try
      Conn.Database := ':memory:mydb';             // or 'C:\data\my.duckdb'
      Conn.Options.Values['threads'] := '4';
      Conn.Open;
      Writeln('DuckDB version: ', Conn.Version);

      Conn.ExecSQL('CREATE TABLE sales(id BIGINT, region VARCHAR, amount DECIMAL(12,2), ts TIMESTAMP)');

      // bulk insert with the appender (fastest: positional values)
      App := TDuckDBAppender.Create(nil);
      try
        App.Connection := Conn;
        App.TableName := 'sales';
        for I := 1 to 100000 do
          App.AppendRow([I, 'R' + IntToStr(I mod 5), (I mod 1000) / 10, '2026-11-25 10:00:00']);
        App.Close;
      finally
        App.Free;
      end;

      // same table, DataSet-style row building (Append / FieldByName / Post)
      App := TDuckDBAppender.Create(nil);
      try
        App.Connection := Conn;
        App.TableName := 'sales';
        for I := 100001 to 100005 do
        begin
          App.Append;
          App.FieldByName('id').AsInteger := I;
          App.FieldByName('region').AsString := 'R' + IntToStr(I mod 5);
          App.FieldByName('amount').AsFloat := (I mod 1000) / 10;
          App.FieldByName('ts').AsDateTime := Now;
          App.Post;              // sends the row to DuckDB
        end;
        App.Close;
      finally
        App.Free;
      end;

      // parameterised query -> dataset
      Q := TDuckDBQuery.Create(nil);
      try
        Q.Connection := Conn;
//        Q.SQL.Text := 'SELECT region, count(*) AS n, sum(amount) AS total ' +
//                      'FROM sales WHERE id > :minid GROUP BY region ORDER BY region';
        Q.SQL.Text := 'SELECT count(*) AS n, sum(amount) AS total FROM sales';
//        Q.ParamByName('minid').Value := 10;
        Q.Open;
        while not Q.Eof do
        begin
          Writeln(
                  Q.FieldByName('n').AsLargeInt, #9,
                  Q.FieldByName('total').AsFloat:0:2);
          Q.Next;
        end;
      finally
        Q.Free;
      end;

      // DuckDB can query files directly, e.g. read_parquet / read_csv
      Writeln('Scalar: ', VarToStr(Conn.ExecScalar('SELECT sum(range) FROM range(10)')));

      // a second, independent connection sharing the SAME in-memory database as Conn,
      // via the ShareWith property (handy when you already hold a live connection object)
      Conn2 := TDuckDBConnection.Create(nil);
      try
        Conn2.ShareWith := Conn;   // Conn must already be Open
        Conn2.Open;
        // Conn2 sees the 'sales' table created earlier through Conn
        Writeln('Rows seen via Conn2: ', VarToStr(Conn2.ExecScalar('SELECT count(*) FROM sales')));
        Conn2.ExecSQL('INSERT INTO sales VALUES (999999, ''RX'', 1.23, ''2026-12-04 00:00:00'')');
        Writeln('Rows seen via Conn after Conn2 insert: ', VarToStr(Conn.ExecScalar('SELECT count(*) FROM sales')));
      finally
        Conn2.Free;    // only drops the shared refcount, does not close the database
      end;
    finally
      Conn.Free;
    end;

    // Named in-memory database: like duckdb.connect(':memory:mydb') in Python, two
    // completely independent TDuckDBConnection instances that use the SAME name in
    // Database share the same data - no ShareWith needed, works even if the
    // connections don't know about each other. The data also survives even
    // after EVERY connection using the name has closed (unlike plain ':memory:'),
    // so a later connection with the same name still finds it.
    NamedConn1 := TDuckDBConnection.Create(nil);
    NamedConn1.Database := ':memory:mydb';
    NamedConn1.Open;
    NamedConn1.ExecSQL('CREATE TABLE t(id INTEGER); INSERT INTO t VALUES (1)');
    NamedConn1.Free;    // closes NamedConn1's cursor only - 'mydb' and its data stay alive

    NamedConn2 := TDuckDBConnection.Create(nil);
    try
      NamedConn2.Database := ':memory:mydb';   // same name -> finds the SAME data back
      NamedConn2.Open;
      Writeln('Rows seen via NamedConn2 (after NamedConn1 closed): ',
              VarToStr(NamedConn2.ExecScalar('SELECT count(*) FROM t')));
    finally
      NamedConn2.Free;
    end;

    // 'mydb' is still alive here (NamedConn2 closing didn't drop it either) -
    // release it explicitly once truly done with it, to free its memory:
    // ---- Parquet: save a memory table to a local file other programs can read ----
    NamedConn1 := TDuckDBConnection.Create(nil);
    try
      NamedConn1.Database := ':memory:mydb';
      NamedConn1.Open;
      NamedConn1.SaveTableToParquet('sales', 'd:\test\t.parquet');                 // whole table
      NamedConn1.SaveQueryToParquet('SELECT * FROM sales where id > 80000', 'd:\test\t_part.parquet');
      NamedConn1.LoadTableFromParquet('t_copy', 'd:\test\t_part.parquet');          // read it back
      Writeln('Rows in t_copy: ', VarToStr(NamedConn1.ExecScalar('SELECT count(*) FROM t_copy')));
    finally
      NamedConn1.Free;
    end;

    DuckDBReleaseNamedMemoryDB('mydb');
  except
    on E: Exception do Writeln(E.ClassName, ': ', E.Message);
  end;
  Readln;
end.
