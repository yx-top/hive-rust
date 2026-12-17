# Hive 兼容基线

截至 2026-12-17，唯一目标版本为 Apache Hive 4.2.1，正式发布于 2026-08-24。正式标签和解引用提交记录于 [manifest.json](4.2.1/manifest.json)。版本来自 Apache 官方下载页，源文件来自 Apache Hive 仓库的固定提交。

完整归档有 78 份 POM、5,230 个查询脚本和 1,831 个 Java 测试源码候选文件。见[官方测试执行与兼容性复核](../docs/upstream-testing.md)。Java Maven 全量执行尚未通过。原有 `sources.jsonl` 仅收录早期抽样的 17 份文件。另有 Linux Docker 上的[双端 SQL、双向文件互读及性能对照](4.2.1/benchmark.md)。

## 已验证的互通范围

以下用例在 Windows x86_64 GNU、Rust 1.99.0 的本地调试构建中通过。[复现命令](../README.md#复现验证)包含独立客户端版本及服务启动方式。

| 验证入口 | 覆盖范围 |
| --- | --- |
| [官方 Thrift 定义](../tools/idl-e2e.py) | thriftpy2 0.7.3 使用固定版本的 `TCLIService.thrift` 与 `hive_metastore.thrift` 生成 Python 客户端。HS2 协商 V11，验证八类数据、分页、重绕与无效句柄。HMS 核对数据库、表、字段、分区及缺失对象异常。fb303 引用固定在 Apache Thrift 0.9.3。 |
| [通用客户端](../tools/thrift-e2e.py) | PyHive 0.7.0 通过 NOSASL 写入、查询并核对 NULL 与类型，hmsclient 0.1.1 读取同一目录的元数据，核对删表行为。 |
| [上游仓库样本](../tools/upstream-data.py) | 直接读取指定提交的 `data/files/kv1.txt` 共 500 行、`part.orc` 和 `part.parquet` 各 26 行 9 列。逐行比较并保留重复项。按零件键跨格式连接得到 25 个不同键和 28 行。 |
| [列式文件互读](../tools/columnar-e2e.py) | PyArrow 19.0.1 与 Rust 双向读写 ORC 和 Parquet，覆盖空文件、两次写入、自表覆盖、NULL、Unicode 和高精度整数。 |
| [本地 HDFS](../tools/hdfs-e2e.py) | 一个 NameNode、三个 DataNode 和一个 WebHDFS 网关。TEXTFILE、ORC、Parquet 可查询与追加，删外表后数据保留。 |

`4.2.1/cases.json` 提供两组从实际读取的上游查询派生的用例。每组有 `setup` 语句数组、`query` 与 JSON 类型的 `rows`。测试在独立空 catalog 中逐条执行 `setup`，再执行 `query`，按 `comparison=row_multiset` 核对结果。`adaptation` 记录为当前类型子集作出的修改，预期来自上游字面量，原版运行结果仍待取得。

## 复核

在仓库根目录运行 `python compat/refresh-baseline.py`。脚本取得固定提交完整 Git 树，要求返回结果没有截断，核验选定文件的 Git blob SHA-1，记录 SHA-256、字节数和上游测试方法行号。结果写入 `4.2.1/sources.jsonl` 与 `4.2.1/modules.json`。脚本需要 Python 标准库和网络。

`modules.json` 枚举上游 Maven 工程，后续逐个归类为运行能力、协议、格式、工具、测试或构建工程。该清单当前状态为 `inventory_only`。`sources.jsonl` 是第一批来源，尚需按模块持续补齐外部行为要求。

## 第一批语义边界

| 范围 | 固定来源 | 验证内容 |
|---|---|---|
| HiveQL | `parser/.../HiveParser.g`、`IdentifiersParser.g` | 标识符、关键字、字面量、语句边界、DDL/DML 语法与错误 |
| 数据库与表 | `TestDatabases.java`、`TestTablesCreateDropAlterTruncate.java` | 大小写、重复创建、缺失对象、列定义、默认库、存储描述符和删除行为 |
| INSERT VALUES | `insert_values_non_partitioned.q`、`insert_values_nonascii.q` | 多行、NULL、类型、非 ASCII 字符、写入后扫描 |
| 文本序列化 | `LazySimpleSerDe.java`、`LazySerDeParameters.java`、`TestLazySimpleSerDe.java` | 分隔符、转义、NULL 标记、缺列/多列、UTF-8、数值转换 |
| 筛选与限制 | `udf_isnull_isnotnull.q`、`input_limit.q` | 三值逻辑、NULL 筛选、LIMIT 边界与结果多重集 |
| HMS | `hive_metastore.thrift` | 数据库、表、分区、异常、事务和版本化 Thrift 字段 |
| HiveServer2 | `TCLIService.thrift` | 会话、执行操作、状态、结果元数据、Fetch、取消和关闭 |

表中的 `...` 用于阅读，精确完整路径和 blob 在 `sources.jsonl` 中。引用一个上游测试文件需要进一步拆解其每个行为，记录本次实现支持的子集和差异。

Hive 默认 LazySimpleSerDe 字段分隔符为字节 `0x01`，默认 NULL 标记为 `\N`。TSV 对应显式分隔符配置。原版默认表格式、事务属性及 managed/external 生命周期也需要单独核对。自定义 JSON catalog 的磁盘格式应声明为 Rust 本地格式，HMS 兼容需要通过其公开协议验证。

官方 Hive 4.2.1 标明 Hadoop 3.4.1 与 Tez 0.10.5。联调使用以 Hadoop 3.5.0 为目标的邻仓 `hadoop-rust` 本地构建，HTTP 网关使用同源重定向和简单用户身份。Apache Hadoop 原版集群、跨主机重定向和安全模式仍待验证。

## 持续补齐的范围

1. 将全部 Maven 工程归类，枚举 HiveConf 配置、语法、UDF、SerDe、格式、Thrift 方法、CLI 与权限行为。每项分配稳定 ID、来源、正例、反例、故障场景和证据。
2. 补齐复杂类型、DECIMAL/时间语义、表达式、聚合、JOIN、窗口、子查询、视图、优化器、统计信息、分区与桶、事务/ACID、compaction、并发和恢复。
3. 补齐 HDFS 与对象存储、ORC/Parquet/Avro 等格式、Iceberg/存储处理器、复制、导入导出、物化视图、锁和授权、Kerberos/令牌、审计、运维和升级迁移。
4. 无 JVM 发行物为 Java UDF、Java SerDe、hooks、storage handlers 与执行插件提供原生迁移接口，并逐项记录行为差异。执行后端与 Tez/LLAP 相关语义需要专门设计和验收。

## 验收证据

使用隔离的原版参考环境产生版本固定的输入、配置、返回、异常与数据样本，再用同一输入驱动 Rust 入口。SQL 在缺少 ORDER BY 时按结果多重集比较，LIMIT 场景按合法结果集合核对。保存原版重复运行记录及最小差异样本。

持久化测试覆盖写入过程被中断、响应丢失、重试、并发写入、损坏与重启恢复。HMS/HS2 采用原版客户端到 Rust 服务和 Rust 客户端到原版服务交叉验证。数据格式用独立读取器验证字节、NULL 与类型。性能在相同数据、硬件、安全和落盘策略下对比吞吐、延迟、CPU、内存和恢复耗时。

每次运行记录场景 ID、原版提交、Rust 提交、配置摘要、输入摘要、执行日志、结果分类和清理结果。发布评审同时统计未评估来源、未实现行为、缺失证据和未解释差异。
