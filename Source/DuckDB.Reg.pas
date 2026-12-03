unit DuckDB.Reg;

interface

procedure Register;

implementation

uses System.Classes, DuckDB.Components;

procedure Register;
begin
  RegisterComponents('DuckDB', [TDuckDBConnection, TDuckDBQuery, TDuckDBCommand, TDuckDBAppender]);
end;

end.
