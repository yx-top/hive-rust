# Hive Rust 单机服务手册

适用范围为单机、可信管理员、受控客户端和本地持久卷。两个独立进程通过同一个 JSON catalog 和操作系统文件锁协调。单条语句持有排他锁直到结束。异步接口可响应取消和轮询，长查询仍会阻塞同目录的其他语句。这个部署没有多节点容错、分布式调度和 Hive ACID 事务。

## 构建与验收

在项目根目录执行。需要 Linux 容器、Docker Compose v2 或以上版本。构建脚本只将 Cargo 配置和 crates 只读挂载到构建容器，运行镜像只复制两个 Linux 二进制。部署前可用 `BASE_IMAGE` 和 `BUILDER_IMAGE` 指定已审核的镜像摘要。

```sh
export HIVE_IMAGE=hive-rust:local
sh deploy/build.sh
python3 -m pip install --target target/clients PyHive==0.7.0 thrift==0.22.0 hmsclient==0.1.1 cryptography
python3 tools/compose-e2e.py --image "$HIVE_IMAGE"
```

验收脚本生成短期测试证书，使用随机命名的 Compose 项目、卷和回环端口，验证身份、角色、审计与 Parquet 数据跨重建持久化。结束时只移除本次的测试栈和卷。测试身份与密钥不要用于业务。

## 证书和权限

在仓库之外准备独立目录，以下四个文件应只允许服务 UID 10001 与授权运维读取。目录只读挂载至两个服务。不要在此存放 CA 私钥、客户端私钥或其他凭证。

| 文件 | 要求 |
| --- | --- |
| server.pem | PEM 服务证书链，叶证书在前，SAN 覆盖客户端实际使用的主机名或 IP |
| server.key | 匹配的 PEM 私钥，无交互式口令 |
| ca.pem | 可信客户端签发 CA 的 PEM 证书 |
| policy.json | 客户端叶证书 DER 的 SHA-256 小写十六进制指纹与身份角色 |

以下示例从单张已签发的客户端证书生成只读授权，目标文件应为新文件。

```sh
export HIVE_TLS_DIR=/etc/hive-rust/server
python3 - /etc/hive-rust/clients/analyst.pem "$HIVE_TLS_DIR/policy.json" <<'PY'
import hashlib, json, ssl, sys
from pathlib import Path
der = ssl.PEM_cert_to_DER_cert(Path(sys.argv[1]).read_text())
fingerprint = hashlib.sha256(der).hexdigest()
with open(sys.argv[2], "x") as out:
    json.dump({"clients": {fingerprint: {"name": "analyst", "role": "reader"}}}, out)
PY
```

- `reader` 可查询、切换数据库及获取元数据。
- `writer` 另可 INSERT，含覆盖写入。所有表共享该权限，需限制发放。
- `admin` 可执行受支持的 DDL 和 HMS 变更，可注册服务进程有权访问的外部文件或 WebHDFS 地址。仅向可信数据管理员发放。使用挂载隔离和网络出口规则限制进程可访问的资源。私钥和策略不可放入数据仓库。

传入 HS2 用户名时须与证书登记名一致。客户端须验证服务端 CA 和主机名。支持二进制非分帧 Thrift over TLS，无 SASL、Kerberos 或按表授权。客户端接入示例见 [secure-e2e.py](../tools/secure-e2e.py) 中的 `transport`、`hs2` 和 `hms`。策略在启动时加载。轮换时先并列添加新指纹，重建两个服务并确认新证书可用，再删除旧指纹并重建。紧急撤销需要同时关闭存量连接。没有自动证书吊销检查。当前 ring 后端使用传统密钥交换。

## 启停和资源

```sh
export HIVE_TLS_DIR=/etc/hive-rust/server
export HIVE_IMAGE=hive-rust:local
docker compose -p hive-rust -f deploy/compose.yaml config --quiet
docker compose -p hive-rust -f deploy/compose.yaml up -d --wait
docker compose -p hive-rust -f deploy/compose.yaml ps
docker compose -p hive-rust -f deploy/compose.yaml stop
```

Compose 仅在宿主机回环地址发布 HS2 10000 和 HMS 9083。可用 `HIVE_HS2_PORT`、`HIVE_HMS_PORT` 改端口。两个服务使用同一命名卷，固定挂载到 `/var/lib/hive`，使用只读根文件系统，关闭 Linux capabilities 与提权。每个服务限制 2 CPU、5 GiB、128 进程或线程以及 512 MiB 临时空间。用本地文件系统验证原子替换、文件锁及目录同步，避免将两个副本指向不支持可靠文件锁的网络卷。为重写旧表、暂存和恢复备份预留磁盘空间。

| 参数 | 进程默认值 | 语义 |
| --- | ---: | --- |
| --max-connections | 16 | 同时占用的 RPC 连接上限，超出即关闭新连接 |
| --io-timeout-secs | 30 | 握手、每次请求读取和响应写入各自的时间上限。Compose HS2 使用 360 秒 |
| --query-timeout-secs | 300 | HS2 SQL 最长执行时间，客户端可缩短。执行器协作取消，阻塞 I/O 或正在提交的操作可能延迟结束 |
| --shutdown-grace-secs | 30 | 收到 SIGTERM 或 Ctrl+C 后停止接入，等待工作线程结束。Compose 强制退出宽限为 40 秒 |

HS2 每连接最多 16 个会话和 64 个操作，结果预算 64 MiB。单条 SQL 不超过 1 MiB，结果最多 4 MiB 和 100,000 行。每会话同时运行一条语句，进程异步 worker 上限 64。异步调用应轮询 GetOperationStatus，终态后及时 CloseOperation。会话、句柄和缓存随连接释放，断线会请求取消。取消请求可能与成功提交交错。客户端遇到超时、断线或清理错误时先核对提交结果，避免盲目重试追加。

## 监控与恢复

管理接口仅绑定容器内 `127.0.0.1:9000`。GET `/healthz` 检查进程，`/readyz` 检查仓库和目录文件存在、未进入停机、没有累计审计写错误。该探针不执行 SQL。GET `/metrics` 为 Prometheus 文本。可在同网络命名空间内采集，避免直接暴露管理接口。

重点监控 `hive_worker_panics_total`、`hive_audit_errors_total`、`hive_connections_rejected_total`、`hive_authentication_failures_total`、`hive_rpc_denied_total` 和磁盘余量。RPC 错误统计不代表异步 SQL 的最终运行状态。审计文件为卷内 `hs2-audit.jsonl` 与 `hms-audit.jsonl`，记录来源 IP、主体、RPC 名、结果与时长。应用不自动轮转。审计写入失败将使就绪探针失败，但不会撤销已提交的操作。安排外部归档、配额和停机轮转。

托管表写入和 TRUNCATE 使用提交日志。进程中断后，下一次打开 catalog 会在锁内核对提交标识并恢复。未提交时回滚，已提交时清理备份。校验失败时保留现场，停止两个服务并快照整个卷，排查磁盘和外部改动。不要单独删除 journal、锁文件或备份，不要单独回退 JSON。目录保存绝对路径，恢复时保持原容器挂载点。外部表数据与证书另行备份。当前验证覆盖进程异常退出和模拟 I/O 错误，未验证断电、介质损坏及跨机器复制。

## 离线备份和还原

停掉同卷全部写入方，包含两个服务和任何 CLI。Linux Docker 本地卷的示例如下。执行账户需能读取卷并保留文件 UID、GID，备份父目录须存在，备份和恢复目标须为全新路径。

```sh
docker compose -p hive-rust -f deploy/compose.yaml stop
state=$(docker volume inspect hive-rust_state --format '{{.Mountpoint}}')
python3 tools/volume-backup.py backup --state "$state" --backup /backups/hive-001 --services-stopped
python3 tools/volume-backup.py verify --backup /backups/hive-001
python3 tools/volume-backup.py restore --backup /backups/hive-001 --state /srv/hive-restored
```

恢复后将新目录挂载为两个服务的 `/var/lib/hive`，先在隔离环境验证，再切换流量。保留旧卷直到核验结束。不要使用带 `--volumes` 的 down 命令处理业务卷。Docker Desktop 的命名卷位于虚拟机内，应在可直接访问卷的 Linux 环境执行。

备份工具检查文件清单、SHA-256、路径和未完成的提交日志，拒绝链接、特殊文件以及指向卷外的表位置，含 WebHDFS。存在外部表的环境需要独立安排目录及外部数据的一致快照。备份不包含 TLS 和授权文件。哈希用于发现损坏，另需保护备份和清单的真实性。支持使用 `--read-only-snapshot` 读取操作系统强制只读的快照。文件锁不能代替停机。

运行 `python3 -m unittest discover -s tests -p test_volume_backup.py` 检查备份工具。使用 `python3 tools/volume-e2e.py --image "$HIVE_IMAGE"` 在临时目录测试两组 ORC 分区的备份、校验、恢复以及独立写入。Linux 下该容器测试需使用 UID 10001 或 root 保留属主。

[服务验证和性能记录](../compat/4.2.1/benchmark.md)列出了通过的场景与限制。
