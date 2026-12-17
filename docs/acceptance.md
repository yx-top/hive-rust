# Hive Rust 服务验收记录

Linux x86_64 构建标识 7c94f026。可在隔离环境试运行。尚未验证将现有 Apache Hive 集群整体切换到此实现。运行镜像只包含原生服务和 CLI。分布式工具、迁移程序、Kerberos 网关与测试脚本在包内 tools 目录，运行所需 Python 库及系统依赖另行提供。

## 元数据和并发

- [数据库后端](database-metastore.md)在 PostgreSQL 16、MySQL 8.4 真实容器通过重启、冲突、数据库行锁、故障恢复、CLI 和两个服务共享、配置失效后就绪探针返回 503 等验证。权威对象为带 revision 的文档，数据和恢复日志依赖同一路径的共享卷。
- [迁移工具](../tools/HMS-MIGRATION.md)使用 Hive 4.2.1 Thrift 接口，支持预检、可恢复导入和核验。[两套隔离 HMS 验证](../compat/4.2.1/native/migration.json)使用官方 IDL 模拟原版源端。没有连接 Java HMS 或迁移业务数据。托管表需显式转为外部表并保持数据位置，拒绝无法完整表达的对象。
- 并行读使用共享锁，普通写使用排他锁。显式事务为原生托管表创建私有快照，要求硬链接、原子替换和禁止绕过服务直接修改数据文件。开始时会链接所有托管表文件，开销随文件数增长。外部表不参与快照，事务内禁止 DDL 和切换数据库。提交时检查完整目录快照，其他写入也可能触发冲突。遇到序列化冲突应从头重试整个事务。
- 提交通过一次目录切换发布多表新版本。未提交事务断开连接时丢弃。崩溃可能遗留未引用的临时目录或旧版本，检查目录引用后再处理。遇到提交结果不确定时须核查已提交内容。主压缩会解码并重写全部分区。当前每分区一个基文件，没有增量文件，次压缩无合并工作。尚无 Apache ACID 的 ROW__ID、write ID 和 base/delta 文件互操作，未提供 UPDATE、DELETE 和 MERGE。

```sql
CREATE TABLE ledger (id INT, amount DECIMAL(18,2)) STORED AS ORC;
START TRANSACTION ISOLATION LEVEL SNAPSHOT READ WRITE;
INSERT INTO ledger VALUES (1, 12);
SELECT * FROM ledger;
COMMIT;
ALTER TABLE ledger COMPACT 'major' AND WAIT;
```

## 分布式、类型和查询路径

[分片执行](distributed-query.md)支持多进程、独立 HTTPS worker、失败重试和单表聚合。验证使用本机三个进程，覆盖进程被终止、超时、无可用节点及不发布部分结果。通用分布式 JOIN、shuffle 和协调者故障恢复未实现。

[扩展类型](expanded-types.md)覆盖 DECIMAL、DATE、TIMESTAMP、ARRAY、MAP、STRUCT。[PyArrow 25.0.1 独立读取](../compat/4.2.1/native/columnar-types.json)检查了 ORC 与 Parquet 真实类型、38 位小数、负时间戳和嵌套 NULL。i128 中间运算可能溢出，列式时间戳有纳秒范围限制。

内部连接按文件字节数或估算驻留大小选择较小一侧建立索引，并提前排除无法满足谓词的行。ORC 和 Parquet 对整数比较及空值判断执行 Arrow 批筛选，仍由标量条件做最终核对。尚无完整统计代价模型或通用文件页下推。普通全排序在超过 HIVE_SORT_BUFFER_BYTES 后写入临时归并段，默认 32 MiB，允许 4 KiB 至 64 MiB。段总量上限 8 GiB，归并还需额外空间。Compose 默认 /tmp 只有 512 MiB。分组、去重、窗口和连接索引仍有内存上限。

## 认证和授权

[Kerberos 网关](../tools/KERBEROS-GATEWAY.md)使用 SASL GSSAPI 隐私层，每个主体映射到独立后端 mTLS 证书。[临时 MIT KDC](../compat/4.2.1/native/kerberos.json)在当前 Linux 二进制通过 23 项检查。未连接企业 KDC 或验证 Java JDBC。

证书策略可以在客户指纹对应的对象上添加 grants。以下身份只能查询指定列。省略 grants 时保留原有全局角色范围。写入需要 writer 角色及明确指定 write 为 true 和全部列。精确表匹配优先于库内通配符。受限身份无法直接调用 HMS，部分元数据枚举和复杂跨表语句会被拒绝。

```json
{"name":"analyst","role":"reader","grants":[{"database":"default","table":"ledger","columns":["id"]}]}
```

## 验证和边界

- Rust 工作区 134 项测试通过，严格 Clippy 和格式检查通过。Windows 调试版[并发压测](../compat/4.2.1/native/load.json)覆盖 32、64、128 客户端，共 1488 次操作，0 个失败客户端。[事务与权限专项](../compat/4.2.1/native/transactions.json)跨表并发查询 96 次，均读到完整的旧版本或新版本。该轮在最终修正就绪探针之前执行。
- [Linux 运行验收](../compat/4.2.1/native/linux-e2e.json)及[百万行复测](../compat/4.2.1/benchmark.md)使用服务器隔离容器，最终镜像另通过 Compose 重建、mTLS、恢复和独立追加验证。
- [Tez/LLAP 委派](hs2-delegation-and-load.md)需要已经配置目标引擎的 Apache HiveServer2。已验证 TLS 连接、设置回读和错误处理，未验证真实 Tez DAG 或 LLAP daemon，无原生 Tez/LLAP 运行时。短时本机压测无法确定生产容量。
