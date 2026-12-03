program DuckDBDemo;

{$APPTYPE CONSOLE}

uses
  System.SysUtils, System.Variants, Data.DB,
  DuckDB.API in '..\Source\DuckDB.API.pas',
  DuckDB.Components in '..\Source\DuckDB.Components.pas';

var
  Conn: TDuckDBConnection;
  Q: TDuckDBQuery;
  App: TDuckDBAppender;
  I: Integer;
begin
  try
    Conn := TDuckDBConnection.Create(nil);
    try
      Conn.Database := ':memory:';             // or 'C:\data\my.duckdb'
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
    finally
      Conn.Free;
    end;
  except
    on E: Exception do Writeln(E.ClassName, ': ', E.Message);
  end;
  Readln;
end.
