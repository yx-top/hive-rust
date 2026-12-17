# PostgreSQL / MySQL metastore

Hive Rust 可以使用 PostgreSQL 或 MySQL 作为权威元数据存储。CLI、HiveServer2 和 HMS 使用同一套配置，共享数据库 namespace、warehouse 和 metastore 状态路径。未配置数据库时继续使用本地 JSON。

数据库保存带 revision 的完整 catalog JSON 文档，使用事务和条件更新防止覆盖冲突；这不是 Apache Hive 官方关系表 schema，不能将现有 Hive schema 直接作为本实现的数据库。

## 配置

推荐将 SQLx 连接 URL 写入仅服务账户可读的 secret 文件，通过环境变量指定路径：

```powershell
$env:HIVE_METASTORE_DB_URL_FILE = 'D:\secrets\hive-metastore-url'
$env:HIVE_METASTORE_DB_NAMESPACE = 'production'
```

Secret 文件内容为一个连接 URL，例如：

```text
postgres://hive:<percent-encoded-password>@db.example:5432/hive
mysql://hive:<percent-encoded-password>@db.example:3306/hive
```

也可使用 `HIVE_METASTORE_DB_URL`，但它不能与 `HIVE_METASTORE_DB_URL_FILE` 同时设置。连接 URL 支持 SQLx 对应驱动的 TLS 参数。远程连接应配置服务端证书验证；本地测试中的禁用 TLS 配置不适用于生产环境。本项目的容器验证没有覆盖 TLS。

`HIVE_METASTORE_DB_NAMESPACE` 默认为 `default`，允许 1～64 个小写 ASCII 字母、数字、下划线和连字符。启动账户需要在专用数据库中创建表以及读取、插入、更新这些表的权限。首次连接自动创建 `hive_catalog_locks` 和 `hive_catalog_state`。MySQL 表使用 InnoDB。

将相同环境变量传给所有进程，并使用相同路径：

```powershell
.\hive.exe --warehouse D:\hive-state\warehouse --metastore D:\hive-state\catalog.json -e 'SHOW DATABASES'
.\hive-service.exe hiveserver2 --warehouse D:\hive-state\warehouse --metastore D:\hive-state\catalog.json --listen 127.0.0.1:10000 --admin-listen 127.0.0.1:10001
.\hive-service.exe metastore --warehouse D:\hive-state\warehouse --metastore D:\hive-state\catalog.json --listen 127.0.0.1:9083 --admin-listen 127.0.0.1:9084
```

数据库模式不会创建 catalog JSON，但 `--metastore` 仍是必需的稳定状态标识：其旁边保存本地锁和 managed 文件恢复日志。数据库绑定 warehouse 和 metastore 的绝对路径，路径不一致会拒绝打开。各实例必须共享同一状态卷、warehouse 内容和挂载路径；单独共享数据库不构成分布式数据文件系统。

## 从 JSON 迁移

先停止所有写入进程，并备份 JSON、状态目录和 warehouse。配置数据库与一个新的 namespace；使用原来的 warehouse 和 metastore 路径，临时设置：

```powershell
$env:HIVE_METASTORE_IMPORT_JSON = '1'
.\hive.exe --warehouse D:\hive-state\warehouse --metastore D:\hive-state\catalog.json -e 'SHOW DATABASES'
Remove-Item Env:HIVE_METASTORE_IMPORT_JSON
```

当 namespace 尚无 catalog、但本地 JSON 存在时，必须显式启用此开关，才会校验并导入 JSON。数据库中已有 catalog 时始终读取数据库，本地 JSON 即使损坏也不会覆盖数据库。迁移后旧 JSON 保留，但不会同步更新，应作为旧备份管理。不要通过取消数据库配置来切换到该旧 JSON，它可能已经过期。

一旦配置数据库，连接、权限、schema、路径或身份验证错误都会返回失败，不会回退到 JSON。凭据不进入 catalog 和错误诊断。

## 锁、提交与恢复

读操作持有共享文件锁和数据库行锁，写操作持有排他锁。多个读操作可以并行；写入按 namespace 排他执行。每次保存用 revision 条件更新提交数据库。检测到 revision 冲突后必须重新打开并重新执行操作，不能直接覆盖权威状态。

一个已打开的 catalog 使用独立的数据库 guard 连接和数据连接；guard 在操作期间维持锁，而数据连接立即提交每次保存。数据库连接中断会导致当前操作失败，guard 不会透明重连并假装仍然持锁。

managed 数据写入先保存文件恢复意图和备份，再发布文件，并在权威 catalog 中提交文件标记。进程异常退出后，下次打开检查日志：已提交标记保留新文件，未提交意图恢复旧文件。只读打开发现恢复工作时，会释放共享锁，重新取得排他锁并重新加载权威状态，完成恢复后再返回共享读。

提交响应丢失或本地持久化同步失败时，结果可能是 `CommitUncertain`。保留状态目录和恢复日志，恢复数据库可用性后使用相同 namespace、状态路径和 warehouse 重新打开，由权威提交标记决定恢复；不要手工删除恢复日志或盲目重复数据写入。对已丢失提交响应的业务请求，先查询结果再决定重试。

`/healthz` 表示进程可响应；`/readyz` 检查 warehouse、带取消期限的权威 catalog 读取、draining 状态及审计写入错误。数据库不可用或读锁等待超时会返回 503；数据库模式不要求存在 catalog JSON。

## 备份与验证

数据库需要使用 PostgreSQL/MySQL 原生工具备份。现有 `volume-backup.py` 的 JSON 元数据备份不替代数据库备份。为了获得一致恢复点，应停止所有写入进程、确保待恢复日志已处理，再协调备份数据库、warehouse 和状态目录。恢复时保持 namespace、绝对路径与共享挂载布局一致。

本地真实数据库验证使用已有镜像启动带随机所有权标签的临时容器，并仅清理本次创建的容器：

```powershell
python tools/metastore-db-e2e.py --probe-binary target/debug/examples/backend_probe.exe --server-binary target/debug/hive-service.exe --cli-binary target/debug/hive.exe
```

服务验证使用 `target/idl-client/python` 中的 thriftpy2/ply 和缓存的 Apache Hive 4.2.1 IDL。省略两个服务二进制参数可仅运行 backend probe。覆盖数据库权威存储、原生共享/排他行锁、CAS 冲突、journal 崩溃恢复、重启、显式导入、凭据脱敏，以及 CLI、HS2、HMS 共享写入和 readiness。
