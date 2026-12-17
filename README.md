# hive-rust

以 [Apache Hive 4.2.1](compat/README.md) 为兼容目标的原生 Rust 实现。仓库可独立构建，运行 CLI、HiveServer2 和 Metastore 服务均无需 JVM。当前支持单机执行和通过 WebHDFS 访问相邻 `hadoop-rust` 集群。仅实现下列 Hive 功能子集。

服务运维见[单机服务手册](deploy/README.md)，包含双向 TLS、授权、Docker Compose、监控、停机与恢复。版本对比和复测见[实测报告](compat/4.2.1/benchmark.md)。

## 快速运行

在本仓库根目录使用 Rust stable 和 Cargo。下例在本地创建 Parquet 分区表，重复运行时只覆盖指定分区。

```powershell
cargo build --workspace --locked
cargo run --locked --bin hive -- --warehouse ./warehouse --metastore ./metastore.json -e "CREATE TABLE IF NOT EXISTS demo_events (id INT, city STRING) PARTITIONED BY (dt STRING) STORED AS PARQUET; INSERT OVERWRITE TABLE demo_events PARTITION (dt='2026-12-17') VALUES (1,'上海'),(2,'北京'),(3,'上海'); SELECT city, count(*) AS n FROM demo_events WHERE dt='2026-12-17' GROUP BY city ORDER BY n DESC;"
```

预期输出为两行，列之间用制表符分隔。

```text
上海	2
北京	1
```

使用 `-f file.sql` 执行 UTF-8 脚本，也可从标准输入读取。直接运行 `cargo run --bin hive` 进入交互模式，每条语句以分号结束，输入 `quit` 或 `exit` 退出。CLI 会先解析整段脚本，再逐条执行。执行期错误会终止当前批次，之前成功的语句已提交。

| CLI 参数 | 默认值或含义 |
| --- | --- |
| `--warehouse` | `./warehouse`，本地托管表仓库，对应 `hive.metastore.warehouse.dir` |
| `--metastore` | `./metastore.json`，Rust 专用 JSON 目录，对应 `hive.rust.metastore.path` |
| `--database` | `default` |
| `--user` | WebHDFS 用户，依次取 `HADOOP_USER_NAME`、`USER`、`USERNAME`、`hive` |
| `--config` | 读取指定的 Hive XML 配置文件 |
| `--hiveconf KEY=VALUE` | 可重复，覆盖 XML 属性。用 `--hiveconf hive.cli.print.header=true` 打印列名 |

## 查询和存储

- 支持建库、切换库、删除空库、建表、删表、`SHOW DATABASES/TABLES/PARTITIONS`、`DESCRIBE`、`ALTER TABLE ADD/DROP PARTITION`、静态分区写入和单表分区裁剪。托管表支持 `TRUNCATE TABLE` 及按完整分区清空。
- 支持托管表动态分区，如 `INSERT OVERWRITE TABLE dst PARTITION(dt=1,region) SELECT id,region FROM src`。静态键在前，动态键按建表顺序从投影尾部读取。单次最多 1,000 个动态分区，使用约 128 MiB 行缓冲预算。当前拒绝 NULL、空字符串分区键。
- 托管表 INSERT、OVERWRITE、INSERT SELECT、静态与动态分区写入、TRUNCATE 共用文件提交日志。持锁重开目录时，根据提交标识、备份和 SHA-256 恢复。恢复冲突保留现场并拒绝打开。DDL 的数据文件清理、WebHDFS 追加、多语句事务不在此保障内。
- 支持非递归 CTE、UNION ALL / DISTINCT、ROW_NUMBER、RANK、DENSE_RANK、PARTITION BY、多键排序与 NULLS FIRST / LAST。分组后排名可先在 CTE 中聚合，再在外层计算窗口。尚不支持递归 CTE、命名窗口、窗口帧及同层分组与排名。CTE、UNION、窗口使用有预算的内存计算，不支持磁盘溢写。
- 查询支持带别名的 FROM 子查询、算术、比较、三值逻辑、字符串和数值函数、条件函数、CAST、单参数 COUNT DISTINCT 与 HAVING。有限制的排序通过堆保留候选行。整数混合类型等值 JOIN 保留整数精度。
- 支持 `INSERT INTO`、`INSERT OVERWRITE`，来源可为多行 `VALUES` 或 `SELECT`。查询支持常量、列别名、`DISTINCT`、比较、`AND/OR`、`IS [NOT] NULL`、两表同类型键等值 `INNER/LEFT JOIN`、`COUNT/SUM/AVG/MIN/MAX`、`GROUP BY`、`ORDER BY` 和 `LIMIT`。
- 八种基本类型为 `BOOLEAN`、`TINYINT`、`SMALLINT`、`INT`、`BIGINT`、`FLOAT`、`DOUBLE` 和 `STRING`。默认 `TEXTFILE` 使用字节 `0x01` 分隔字段，NULL 标记为 `\N`。写入会拒绝与分隔符、行结束符或 NULL 标记冲突的值。
- `STORED AS ORC` 与 `STORED AS PARQUET` 使用原生 Arrow 读写。读取时检查数据列的数量、顺序、名称与类型。分区键来自元数据，文件内只存数据列。
- 同一 JSON 目录使用进程间文件锁，每条语句独占一次。托管表每张表或每个分区各存一个文件，追加时会重写完整文件。成功后才替换旧文件，支持自表覆盖。新分区拒绝覆盖已存在的文件。删除托管表仅清理登记的数据文件及空目录，删除外部表只移除元数据。
- 日常查询可流式扫描。排序、去重、分组共用约 128 MiB 的数据预算，JOIN 右表索引另有约 128 MiB 的预算。该预算不含解码器、容器和临时行的全部开销。行大小限制为 8 MiB。

## 与 Hadoop Rust 联调

`LOCATION` 可以是本地文件或目录，也可以是 `webhdfs://主机:端口/路径`。本地外部表只读。下例假设 WebHDFS 网关在本机 9870 端口监听，用户 `alice` 对已建空目录 `/hive/events` 有读写权限。用 `cargo run --bin hive -- --user alice` 进入 CLI。

```sql
CREATE EXTERNAL TABLE remote_events (id INT, city STRING)
STORED AS ORC LOCATION 'webhdfs://127.0.0.1:9870/hive/events';
INSERT INTO remote_events VALUES (1, '上海'), (2, NULL);
SELECT id, city FROM remote_events ORDER BY id;
DROP TABLE remote_events;
```

网关使用 HTTP 和简单用户身份，两阶段请求只接受同源重定向。目录扫描跳过以 `.` 或 `_` 开头的条目，拒绝可见子目录。每个远程文件最大 256 MiB，远程列式文件会先下载到临时文件。追加先创建隐藏文件，再通过 RENAME 发布为新的 `part-*` 文件。外部表禁止覆盖，外部分区需先用 `ALTER TABLE ADD PARTITION` 登记。

## 本地 Thrift 服务

在相同目录下分别启动以下两条命令，也可以显式指定同一组 `--warehouse` 和 `--metastore` 路径。

```powershell
cargo run --locked --bin hive-service -- hiveserver2 --listen 127.0.0.1:10000
cargo run --locked --bin hive-service -- metastore --listen 127.0.0.1:9083
```

HiveServer2 支持同步与异步 SQL、取消、超时、结果元数据、分页、关闭操作和会话，以及库、表、列、表类型与基本数据类型的元数据接口。每次请求只执行一条语句，结果暂存在内存，单次操作最多 100,000 行，估算大小最多 4 MiB。Metastore 支持数据库、表、字段和分区查询，以及数据库创建、修改和删除、建表删表、分区增删和批量元数据提交。

两个服务均使用二进制非分帧 Thrift。上述回环地址示例供可信客户端开发使用，具有完整权限。非回环地址必须同时配置服务证书、私钥、客户端 CA 和指纹策略。WebHDFS 访问统一使用服务进程的 `--user`，默认 `hive`。

```python
from pyhive import hive

with hive.connect(host="127.0.0.1", port=10000, auth="NOSASL") as conn:
    with conn.cursor() as cursor:
        cursor.execute("SHOW TABLES")
        print(cursor.fetchall())
```

## 复现验证

```powershell
cargo fmt --all -- --check
cargo clippy --workspace --locked --all-targets -- -D warnings
cargo test --workspace --locked
cargo build --workspace --locked
```

下面的独立客户端仅用于验证。示例使用 PowerShell，Linux 和 macOS 下去掉可执行文件的 `.exe` 后缀并按所在 shell 设置 `PYTHONPATH`。

```powershell
python -m pip install --target target/clients PyHive==0.7.0 thrift==0.22.0 hmsclient==0.1.1 pyarrow==19.0.1 tzdata
$env:PYTHONPATH = (Resolve-Path target/clients).Path
python tools/thrift-e2e.py --service target/debug/hive-service.exe
python tools/columnar-e2e.py --hive target/debug/hive.exe
python tools/upstream-data.py --hive target/debug/hive.exe
python -m pip install --target target/idl-client/python thriftpy2==0.7.3 ply
python tools/idl-e2e.py
python tools/hms-write-e2e.py
python tools/hs2-metadata-e2e.py
python tools/async-e2e.py
python -m pip install --target target/clients cryptography
python tools/secure-e2e.py
python tools/ops-e2e.py
python tools/advanced-sql-e2e.py --hive target/debug/hive.exe
```

`upstream-data.py` 首次运行会下载 Hive 4.2.1 仓库中的三个固定样本，校验 SHA-256，再逐行核对 TEXTFILE、ORC 和 Parquet 及跨格式 JOIN 结果。`idl-e2e.py` 会下载并校验同一版本的 Apache Hive Thrift 定义，通过生成的客户端访问 Rust 服务，报告在 `target/idl-client/report.json`。

HDFS 联调脚本用临时目录和回环端口启动一个 NameNode、三个 DataNode 和一个 WebHDFS 网关，验证三个文件格式的读写和外部文件保留。

```powershell
cargo build --locked --manifest-path ../hadoop-rust/Cargo.toml --target-dir target/interop --bin namenode --bin datanode --bin webhdfs --bin hdfs
python tools/hdfs-e2e.py --hadoop-bin target/interop/debug --hive target/debug/hive.exe
```

## 兼容范围

[Apache Hive 4.2.1 官方测试集接入与复验](docs/upstream-testing.md)记录 Java 参考测试、Rust 原始脚本回放、严格 SQL 对比与尚未通过的项目。当前不能据此宣称与原版等价。

已对照原版 Apache Hive 4.2.1 的 SQL 行为、双向数据读写和单机性能。见[对照报告](compat/4.2.1/benchmark.md)和[兼容基线](compat/README.md)。当前未实现原版 HMS 数据库迁移、全量 HiveQL、完整 DECIMAL 和复杂类型、Hive ACID、Kerberos、Tez/LLAP 或分布式执行。查询值正确时仍可能存在结果类型差异。
