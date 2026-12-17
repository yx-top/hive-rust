# Apache Hive 4.2.1 和 hive-rust 实测

本文的 SQL 对照来自历史构建。当时成功只要求值或报错结果匹配。补上返回类型和 SQLState 校验后，旧记录严格通过 26/33，修复后 Windows 版本对同一批历史 Java 结果重放通过 33/33。详见[官方测试与严格复核](../../docs/upstream-testing.md)。本轮没有重新测量双端性能。

## 服务增强版独立复测

加入异步执行、超时、mTLS、审计和写入恢复后，在同一台 Linux 服务器重新编译 Rust 1.99.0 release，启用仓库的 thin LTO。服务二进制 SHA-256 为 `8718a32b1a1b8c1caba1817a520cb13a26419b60aefef30b815fa0a20466c113`。隔离 Docker 容器使用 UID 10001、2 CPU、5 GiB 内存、只读根文件系统和回环网络。数据集、SQL 与下节原始报告一致，事实表及维表字节数和 SHA-256 已核对。每项预热 1 次、测量 5 次，30 次执行的结果签名均与历史两端匹配。

| 查询 | 中位数 ms | P95 ms |
|---|---:|---:|
| 全表 COUNT、SUM | 617.2 | 655.1 |
| 双条件过滤、聚合 | 586.0 | 713.2 |
| 分组 | 864.1 | 965.9 |
| 小维表 JOIN | 1121.2 | 1192.5 |
| 双键排序取前 25 行 | 861.4 | 920.9 |

[逐轮记录](linux-perf.json)使用容器内 Python 标准库客户端同步执行并取回、解码全部行，未开启 TLS 或审计，未进行 PyHive 元数据 RPC，未计入关闭操作。原版 Apache Hive 没有在这一轮同时复跑，因此不据此计算新版对原版的加速比。mTLS 另做功能验证。

[Linux 非 root 服务验证](linux-e2e.json)共 17 项，覆盖两轮 HS2 和 HMS 启停、读回持久化数据、空闲连接回收、探针、SIGTERM 退出及 CLI 独立复核。在 Linux 非 root 环境执行以下命令可复测。

```sh
python3 tools/linux-e2e.py --binary target/release/hive-service --hive target/release/hive
python3 tools/linux-perf.py --binary target/release/hive-service --rows 1000000 --rounds 5
```

本地还使用同一 Linux 二进制构建 Debian 12.12 slim 运行镜像，通过 [Compose 客户端测试](../../tools/compose-e2e.py)。两个容器在强制双向 TLS 下共享同一持久卷。三种角色、拒绝越权、审计、重建后 Parquet 数据和元数据均验证通过。

## 初版与原版的同场对比

2026-12-17 在同一台 Linux x86_64 服务器上，通过两个 Docker 容器的 HiveServer2 端口执行相同 SQL。每端限制 2 CPU、5 GiB 内存。双方读取同一份只读的本地 TEXTFILE，事实表 1,000,000 行（24,653,530 字节），维度表 64 行。每个场景每端预热 1 次、计时 5 次，交替决定先运行哪一端。客户端 PyHive 0.7.0、Thrift 0.22.0，以 NOSASL 长连接计时，从提交 SQL 到取回全部结果。建表、数据生成与服务启动均不计入。

| 查询 | Apache 中位数 ms | Rust 中位数 ms | Apache / Rust | Apache P95 ms | Rust P95 ms |
|---|---:|---:|---:|---:|---:|
| 全表 COUNT、SUM | 3155.4 | 634.4 | 4.97× | 3277.7 | 729.2 |
| 双条件过滤、聚合 | 3164.6 | 667.9 | 4.74× | 3246.2 | 691.6 |
| 按 64 个桶分组 | 3150.5 | 847.0 | 3.72× | 3964.9 | 985.0 |
| 小维表 JOIN，过滤前 64 个 ID | 3317.5 | 1104.5 | 3.00× | 3471.8 | 1183.6 |
| 双键排序取前 25 行 | 4223.2 | 938.5 | 4.50× | 5112.7 | 1010.9 |

[完整逐轮结果及输入哈希](perf-1000000.json)记录 60 次执行和 30 对比较，含预热。各轮查询均与独立生成的预期值匹配，双端比较全部相等。P95 仅为 5 次样本插值。Rust 有界排序只保留前 K 个候选项。原版使用本地 MapReduce，延迟包含任务调度成本。未清空操作系统文件缓存，也未隔离共享宿主机其他作业。测试范围限于单机串行查询，不足以推断 Tez、LLAP、HDFS、多用户吞吐、生产分布式性能或 CPU 和内存消耗。

## 对照环境

- 使用 Apache 发布的 `apache-hive-4.2.1-bin.tar.gz`，SHA-256 为 `525c2d8b8ba28b808df361a8277d2af655a257d063ea2c9799790009b843a245`。Hadoop 3.4.1，Temurin OpenJDK 21.0.13.1，内嵌 Derby。分别按 Apache 提供的 SHA-256 和 SHA-512 校验两个发行包。原版服务启动日志显示 Hive 4.2.1。
- 原版通过 [reference-hs2.sh](../../tools/reference-hs2.sh) 写入 hive-site.xml，选择本地 MR，禁用 Hive 查询结果缓存。原始计时 JSON 的 `reference_setup` 由当时工具固定生成，误写了 `--hive-init`。该次运行没有传这个参数，已修正后续工具的记录方式。
- Rust 1.99.0，Linux release 构建，`CARGO_PROFILE_RELEASE_LTO=false`，服务 SHA-256 为 `d1eaf05ff8e2f29f2e88a04e925e4f5b0629ba66443072d2cf3b9da17cc8ecf8`。两端使用相同的 Debian Bookworm 基础镜像。原版容器禁用外部网络，Rust 与测试客户端共享其网络命名空间，服务只在回环地址监听。

## 功能差异和格式互读

[SQL 差异明细](sql-comparison.json)使用另一个 10,000 行数据集。30 条有效查询的值与顺序要求均匹配。3 条无效 SQL 两端均报错，检查失败类别限于是否返回错误。4 条有效查询的类型描述仍不同。

| 场景 | Apache Hive | hive-rust |
| --- | --- | --- |
| 未指定类型的 NULL、全 NULL 的 COALESCE | NULL_TYPE | STRING_TYPE |
| 含小数的除法、ROUND 小数 | DECIMAL_TYPE | DOUBLE_TYPE |

[双向互读记录](cross-files.json)覆盖 TEXTFILE、ORC、Parquet 各两个方向。两端各自产生原始文件，核实字节哈希后由对方直接读取。每种格式每个方向验证 3 行，包含中文、NULL、空字符串、布尔值和大于 2⁵³ 的 BIGINT，六项均通过。这些样本未覆盖压缩组合、复杂类型或模式演进。

## 复现

在独立 Linux 测试目录准备上述版本，解压得到 `apache-hive-4.2.1-bin`、`hadoop-3.4.1`。使用 `python3 -m pip install --target jre jdk4py==21.0.13.1` 准备 Java，给测试客户端安装 PyHive 与 Thrift。把 Linux release 二进制放在 `target/release`，将本仓库的 `tools` 放在该目录下。两端需要挂载相同绝对路径的 datasets。下列命令使用独立容器名，需要 Docker 与 nsenter 权限。运行前确认 10000、10001 两个端口均在该命名空间内可用。

```bash
set -eu
mkdir -p orig native datasets tez
ref=$(docker run -d --network none --hostname hive-ref --add-host hive-ref:127.0.0.1 \
  --cpus 2 --memory 5g -v "$PWD:/ref:ro" -v "$PWD/datasets:$PWD/datasets:ro" \
  -v "$PWD/orig:/work" -w /work rust:1.99-bookworm bash /ref/tools/reference-hs2.sh)
native=$(docker run -d --network "container:$ref" --cpus 2 --memory 5g \
  -v "$PWD/target/release:/exe:ro" -v "$PWD/datasets:$PWD/datasets:ro" \
  -v "$PWD/native:/work" -w /work rust:1.99-bookworm \
  /exe/hive-service hiveserver2 --listen 127.0.0.1:10001)
trap 'docker rm -f "$native" "$ref"' EXIT
run_client() { nsenter -t "$(docker inspect -f '{{.State.Pid}}' "$ref")" -n python3 "$@"; }
run_client - <<'PY'
import socket, time
for port in (10000, 10001):
    for attempt in range(120):
        try:
            socket.create_connection(("127.0.0.1", port), 1).close()
            break
        except OSError:
            time.sleep(1)
    else:
        raise TimeoutError(port)
PY
run_client tools/perf.py --data-dir "$PWD/datasets" --rows 1000000 --warmups 1 --rounds 5 --timeout 120 --output perf.json
run_client tools/perf.py --data-dir "$PWD/datasets" --rows 10000 --generate-only --output generated.json
manifest=$(python3 -c 'import json;print(json.load(open("generated.json"))["dataset"]["manifest"])')
run_client tools/compare-sql.py --dataset "$manifest" --hive-port 10000 --rust-port 10001 --output sql.json
run_client tools/cross-files.py --output files.json
```

测试目录应使用一次性的独立路径。原始报告里的服务器临时路径在验证结束后已清理。复跑会产生新的外部表名和数据目录。
