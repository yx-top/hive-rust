# Apache Hive 4.2.1 官方测试集与 Rust 兼容性核验

目标提交为 [5399e73a](https://github.com/apache/hive/tree/5399e73aade192795d867ae6be9c6423068024f6)。当前整体验收未通过。以下三种证据必须分开评审。

| 检查 | 结果 | 能说明什么 |
| --- | --- | --- |
| [Java 原版 Maven 实测](../compat/4.2.1/upstream/java-execution.json) | storage-api 单独运行 210 项通过。第一轮全量运行到第 8/78 个模块，301 项中 298 通过、1 失败、2 跳过 | 原版运行环境和上游测试自身的状态。两轮有重叠，不能相加 |
| [Rust CLI 全部原始脚本](../compat/4.2.1/upstream/fac19efd/files/summary.json) | 5,230 个文件均有执行记录，绝大多数尚未通过结果比对 | 标出实际入口遇到的兼容性差距，不能代替 Java QTest 驱动 |
| [严格 HS2 复测](../compat/4.2.1/upstream/sql-comparison-final.json) | Windows Rust 新构建与历史 Java 原始结果比对 33/33 | 覆盖单独设计的 30 个正例和 3 个负例，未在本轮重启 Java HS2 |

## 官方来源和 Java 执行

在项目根目录下载固定归档。校验工具会拒绝不同的 SHA-256。首次执行生成本地逐文件清单，后续使用 `--check` 验证已有清单。工具从同一归档提取脚本、预期及样本，不写回上游。

```powershell
New-Item -ItemType Directory -Force target/upstream
curl.exe -fL https://codeload.github.com/apache/hive/tar.gz/5399e73aade192795d867ae6be9c6423068024f6 -o target/upstream/hive.tar.gz
python tools/upstream-inventory.py --archive target/upstream/hive.tar.gz
python tools/upstream-inventory.py --archive target/upstream/hive.tar.gz --check
python tools/upstream-drivers.py check
python tools/upstream-drivers.py select ql/src/test/queries/clientpositive/union22.q
```

[清单](upstream-inventory.md)覆盖 21,842 个常规文件、78 个 POM、1,831 个 Java 测试源码候选、5,230 个 .q 和 5,267 个预期输出文件。源码文件数量不能代表实际测试数。[驱动映射](upstream-drivers.md)从 34 个 Java 入口静态推导出 5,179 个有默认归属的脚本，留下 51 个未分配。存在一份脚本对应多个环境的情况，不能用文件数替代 profile 执行数。

[Java 执行说明](upstream-java.md)列出 JDK 21、Maven、独立依赖库、失败恢复和 Jenkins profile。Linux 或 WSL 内使用专用测试环境，避免连接生产存储。全量尝试使用下列命令，环境变量指向已有运行时。

```sh
python3 tools/upstream-java.py --archive target/upstream/hive.tar.gz \
  --java-home "$JAVA_HOME" --maven "$(command -v mvn)" --mode itests \
  --repository /tmp/hive-4.2.1-test-repo --timeout 43200 --output target/java-full
```

首轮 Java 全量测试在 hive-standalone-metastore-common 的 RetryTest.testRetryFailureWithDelayMoreThanTimeout 第 119 行失败，断言要求实际耗时至少 180 秒，后续 70 个 Maven 工程被跳过。换用新解压的源码并从该模块续跑，77 项中 74 项通过、2 项跳过、同一断言再次失败。该时间问题的根因尚未确定。两次证据独立保存，没有改动原版测试或 .q.out。仅执行 Maven 构建、空驱动或跳过测试不构成通过。

## Rust 原始脚本与语句回放

`upstream-qtest.py` 运行本地 Linux 镜像，使用非 root、无网络、只读根目录、临时内存盘、无主机目录挂载，单脚本默认超时 5 秒。按脚本新建独立目录和 catalog，执行原始文件字节。遇到不支持的语句可能在文件中途停止。仅对声明了 src、src1 的用例加载固定 kv1.txt、kv3.txt 外部表。统计信息、完整 QTest 指令、其他夹具、Tez、LLAP 和存储处理器还未复现。

```sh
python tools/upstream-qtest.py --image hive-rust:qtest-fac19efd --mode files --output target/replay-files
python tools/upstream-qtest.py --image hive-rust:qtest-fac19efd --mode statements --output target/replay-statements
python tools/upstream-check.py --current target/replay-files --baseline compat/4.2.1/upstream/fac19efd/files
python tools/upstream-check.py --mode statements --current target/replay-statements --baseline compat/4.2.1/upstream/fac19efd/statements
```

可将镜像名替换为包含最新 Linux CLI 的本地服务镜像。每次使用全新输出目录。原始脚本探测发现差异或未核验项时退出 1。独立检查工具重算来源和期望摘要、逐条比对身份、记录数量、状态和汇总，支持读 results.jsonl 或 results.jsonl.gz。基线检查只判定是否丢失已有匹配、产生新的异常成功、执行错误或进程故障，退出 0 不表示全量兼容。

Linux 服务构建 fac19efd 对应 CLI SHA-256 为 `7ca68fdb0e481b601f5f9da82ac63799992d8a53599f00b15610080dcc22783e`。本轮数据详情及原始构建 7c94f026 的基线均保存于 [upstream](../compat/4.2.1/upstream/)。

| 原始脚本结果 | 数量 |
| --- | ---: |
| 正例执行错误，包含不支持的语法和缺失前置条件 | 4,108 |
| 正例执行成功，缺少可靠的结果比对 | 15 |
| 正例标准输出一致 | 3 |
| 正例标准输出不同 | 3 |
| 负例报错，整批未核验错误类别 | 1,100 |
| 负例意外成功 | 1 |

只有脚本内容能按顺序对齐唯一候选 .q.out 中全部查询、前后钩子一致且无未知配置时，才对标准输出按字节核验，保留顺序、重复值及换行。三项不一致为 cast2.q 的浮点显示、cast4.q 的日期转换和 min_structvalue.q 的结构体聚合。标准输出比较无法确认协议类型。另有 [11,968 个查询片段](../compat/4.2.1/upstream/fac19efd/statements/summary.json) 单独诊断，259 个输出匹配、113 个不同、11,596 个执行错误。片段没有回放此前所有建表、会话配置等前置操作，其结果不得计入整文件通过数。

[跨版本检查](../compat/4.2.1/upstream/fac19efd/files/comparison.json)发现一个新回归 decimal_precision_1.q。检查原版 TypeCheckProcFactory 的数字后缀处理后，修正了小写 bd 被误接受的问题。最后这项修改仅在 Windows 重新构建并验证，未回写 Linux 报告。对两轮发现的 [6 个异常成功负例](../compat/4.2.1/upstream/negative-categories.json) 独立核验，6 项均拒绝且错误类别符合预期。该专项未比较完整错误文案。

```powershell
python tools/upstream-negative.py --cli target/debug/hive.exe --output target/negative-recheck.json
python -m unittest discover -s tests -p 'test_upstream*.py'
python -m unittest discover -s tools -p test_compare_sql.py
```

## 严格 SQL 比对与发布条件

[历史重评](../compat/4.2.1/upstream/sql-comparison-strict-review.json)将早期 33 项的通过数收紧至 26。4 项返回类型和 3 项 SQLState 不同。修复后对照历史原版记录重放，最终 Windows 服务 SHA-256 为 `8074eb6c969d06df3420cdce74d61320cfd5a57f3b2f9762aebacc18478a632a`。比较要求结果值、排序规则、列类型码、负例错误类别和 SQLState 一致，输入核对两份文件的大小和 SHA-256。详见[重放与双端执行](sql-comparison.md)。

上线前应分别核验官方 Java 运行、目标集群所用 profile 和驱动，以及 Rust 对应的外部行为。Java 内部类测试需映射到 Rust 等价测试、协议测试或故障注入，逐条证明覆盖。缺少环境、未分配、未执行、意外成功、错误未归类、结果和类型差异都应在发布评审中保留。当前未取得全量通过证据，不能据此替换生产集群。
