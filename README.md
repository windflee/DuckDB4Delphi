# DuckDB4Delphi — DuckDB 2.0 组件库

基于 **DuckDB 2.0.0 LTS**（2026-10-21 发布）官方 C API，动态加载 `duckdb.dll` / `libduckdb.so` / `libduckdb.dylib`。

## 组件（组件面板页 "DuckDB"）
| 组件 | 用途 |
|---|---|
| `TDuckDBConnection` | 打开文件库或 `:memory:`；`Options` 写 DuckDB 配置（`threads=4`、`memory_limit=2GB`…）；`ExecSQL`、`ExecScalar`、事务、`Interrupt` |
| `TDuckDBQuery` | 继承 `TFDMemTable`，可直接连 DBGrid / LiveBindings；支持 `:name` 和 `?` 参数；`MaxRows` |
| `TDuckDBCommand` | 带参数执行 DDL/DML，返回 `RowsAffected` |
| `TDuckDBAppender` | 高速批量插入 `AppendRow([...])` |

## 安装
1. 从 https://github.com/duckdb/duckdb/releases 下载 v2.0.0 的 `libduckdb-windows-amd64.zip`，把 `duckdb.dll` 放到 EXE 同目录（设计期还需放到 IDE 能找到的 PATH 中，注意 IDE 位数与 DLL 匹配）。
2. 打开 `Packages/DuckDB4DelphiR.dpk` → Build；再打开 `DuckDB4DelphiD.dpk` → Install。
3. 把 `Source` 加入 Library Path。

要求：Delphi XE7 及以上，含 FireDAC（Professional 版以上）。

## 类型映射
BOOLEAN→Boolean，TINYINT/SMALLINT→Smallint，INTEGER→Integer，BIGINT/UBIGINT→Largeint，FLOAT/DOUBLE/DECIMAL/HUGEINT→Float，DATE→Date，TIME→Time，TIMESTAMP(_S/_MS/_NS/_TZ)→DateTime（UTC），VARCHAR→WideMemo，BLOB→Blob。
其他类型（LIST、STRUCT、MAP、UUID、INTERVAL、ENUM…）请在 SQL 中 `CAST(x AS VARCHAR)`。

## 注意
- 查询结果全部缓存到内存，大结果集请用 `MaxRows` 或 `LIMIT`。
- 单个连接非线程安全，多线程请每线程一个 `TDuckDBConnection`。
