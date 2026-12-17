# Hive 4.2.1 查询文件到官方 Java driver 的映射

`tools/upstream-drivers.py` 从已校验的本地 Apache Hive 归档和 inventory 生成默认 QTest 路由。给定 `.q`，它输出有源码依据的 Java 入口、Maven 模块/profile、配置路径和可执行 argv；没有依据的查询保留为未分配，不自动强塞给 `TestCliDriver`。

工具不联网、不执行 Maven、不声称相应测试已通过。所输出 argv 应在匹配版本的 **Apache Hive 源码 checkout** 中执行，不是在 Rust workspace 中执行。JDK 21、Maven 依赖、外部服务、测试数据和各 driver 的初始化条件需事先满足。

## 重建、审计和选择

```powershell
python tools/upstream-inventory.py --archive target/upstream/hive.tar.gz --check
python tools/upstream-drivers.py build
python tools/upstream-drivers.py check
python -m unittest discover -s tests -p test_upstream_drivers.py -v
python tools/upstream-drivers.py select ql/src/test/queries/clientpositive/union22.q
```

默认输入是 `target/upstream/hive.tar.gz`、`compat/4.2.1/upstream/inventory.json` 和 `target/upstream/inventory.jsonl`，输出为 `compat/4.2.1/upstream/drivers.json`。工具核对固定归档 SHA256、inventory JSONL 摘要和读取的每个源码文件摘要。`check` 从源码重新构建映射并比较输出，失败时不覆盖现有结果。

上面的 `union22.q` 实测选择：

```text
module:       itests/qtest
profile:      itests
driver:       org.apache.hadoop.hive.cli.TestMiniLlapLocalCliDriver
cluster:      LLAP_LOCAL
hive conf:    data/conf/llap
output base:  ql/src/test/results/clientpositive/llap/union22.q.out
```

返回的 argv 对应此命令：

```powershell
mvn -Pitests -pl itests/qtest -am -Dtest=org.apache.hadoop.hive.cli.TestMiniLlapLocalCliDriver -Dqfile=union22.q clean install
```

工具返回所有默认归属的入口，不自行选择某个执行引擎。已知自己需要的 driver 时可增加 `--driver TestMiniLlapLocalCliDriver`，只允许从默认归属中筛选。查询 basename 在多个目录出现时必须传完整归档相对路径。未分配、未知路径或强行指定不匹配的 driver 都返回非零退出码。

`expected_output_base` 是配置 results 目录下的基本输出位置；实际 runner 可能使用输出变体或进一步规范化。`null` 配置字段表示构造函数没有唯一字面量设置，不能当作已解析的最终运行值。例如 ErasureCoding 的 Hive conf 由重载 helper 动态选择，工具明确标记 `dynamic_hive_conf`，不猜测目录。

## 源码核对结果

固定 revision 为 `5399e73aade192795d867ae6be9c6423068024f6`，归档 SHA256 为 `7cb48ffc2f6d664e2956e7cad147512b172050890f0b1f9c908cc8ed7bc4654b`。

发现 33 个 `CliConfigs` 配置类和 34 个引用它们的 Java 测试入口。所有配置类均被引用，所有引用均得到唯一解析；多出来的入口是对同一配置的重复引用，不能当作独立查询文件。

| Maven 模块 | Java 入口数 | 默认 driver-query 对数 |
| --- | ---: | ---: |
| itests/qtest | 23 | 5,059 |
| itests/qtest-iceberg | 6 | 170 |
| itests/hive-blobstore | 2 | 59 |
| itests/qtest-accumulo | 1 | 7 |
| itests/qtest-kudu | 2 | 3 |

从 root POM 验证 `itests` profile 添加 `itests` 模块，再从 `itests/pom.xml` 验证这些 driver 模块确实位于 reactor 声明中。不是依据文件夹名称猜测 profile。

5,230 个 `.q` 中，5,179 个有至少一个可验证默认归属，总计 5,298 个 driver-query 对。其余 51 个保留完整路径和原因：

| 未分配目录 | 数量 |
| --- | ---: |
| ql/src/test/queries/positive | 45 |
| ql/src/test/queries/clientpositive/perf | 6 |

这表示它们没有被本次静态识别的 CliConfigs 默认选择规则分配，不表示没有其他辅助测试使用它们，也不表示 Hive Rust 不支持它们。工具不推测未识别的 Java 测试/旧 harness 的归属。

另有两个 Java 入口默认没有现存查询：`TestMinimrCliDriver` 的 includes 为 `doesnotexist.q`；`MiniDruidLlapLocalCliDriver` 的 includes 为 `druidmini_noop.q`。`TestMiniLlapCliDriver` 还引用不存在的 `temp_table_add_partition_with_location.q`。这些文件缺失会记录在 `missing_include_queries`，不会伪造为已执行用例。

## 默认选择规则及准确性边界

证据来自：

- `Jenkinsfile`：JDK、CI profiles、预编译和 Jenkins 分桶执行流程。
- `CliConfigs.java`：query/results/conf 目录、cluster、include/exclude property keys 和字面量设置。
- 每个 Java driver：实例化的配置类、FQCN、模块位置、split 数。
- `AbstractCliConfig.java`：真正的 query 选择优先级、文件过滤和显式 qfile 行为。
- `itests/src/test/resources/testconfiguration.properties`：21 个 property key 的默认值。
- `SplitSupport.java`、`generate-cli-splits.sh` 和 root/itests POM：split 行为与构建门控。

另一个 `itests/hive-blobstore/src/test/resources/testconfiguration.properties` 只有两个 key，也被列入证据摘要；它不是 `CliConfigs.getTestPropsURL()` 返回的默认 include/exclude 来源，工具不会误用它覆盖主配置。

工具模拟无系统属性覆盖时的 Java 行为：直接列举 query 目录，**不递归**，只取 `.q`，合并 includes，然后减去 excludes。缺失或空的 includesFrom property 不会初始化 Java include set，因此是“不施加 include 过滤”，不能当作“空集合、什么都不运行”。Java properties 的续行、分隔符、转义及重复 key 最后值规则均单测覆盖。

TPCDS CTE 配置的有限 `for` 循环会生成 `cbo_query1.q` 至 `cbo_query99.q`，工具只对识别出的有限字面量循环做展开。未知的动态调用、条件或循环标记为 unresolved，并停止给该配置分配查询。它是针对固定源码形式的保守静态解析器，不是通用 Java 求值器。

所有结论默认没有 `qfile`、`qfile_regex`、`run_disabled`、group property、`clustermode` 等运行时覆盖。实际 `AbstractCliConfig.getQueryFiles()` 中，显式 `-Dqfile` 会绕过 includes；普通用户还可能绕过 excludes，除非强制 exclusions 或用户为 `hiveptest`。因此“换一个 driver 再强塞 qfile 可以启动”不能证明默认归属正确。此工具只为默认已归属的 driver 生成 qfile 命令。

## Jenkins 和 qsplits 的关键区别

固定 Jenkinsfile 使用 JDK 21、`-Pitests,qsplits,dist,errorProne`，先运行 `install -Dtest=noMatches` 预编译，再由 Jenkins `splitTests` 生成 inclusion/exclusion buckets，并运行 antrun 准备步骤和 surefire 测试 goal。JSON 保留对应证据行及源码摘要。

`SplitSupport` 发现同名 `.split0` 类后会让原始 driver 返回空参数。因此在启用 `qsplits` 的旧 classpath 上只运行原始 `TestCliDriver` 可能显示成功却没有执行查询。单文件命令不启用 `qsplits`，并加入 `clean` 清掉旧生成类。若要复现 Jenkins 全量 split，需要运行生成的 split 类和真实分桶流程，不能把单 driver 命令冒充完整 CI。

生成脚本使用 `git grep SplitSupport.process` 发现输入；只有 tar 解包目录、没有 Git index 的环境，不能假定 `qsplits` 会正确生成所有类。单文件映射命令避开该 profile。

该映射给出测试入口和默认路由，不配置 blobstore、Druid、Kafka、Kudu、LLAP、HBase、PostgreSQL TPCDS 元数据和大规模测试数据。所有文件数、driver-query 对数仍是候选执行资产，实际执行必须核对 Surefire 用例数量、跳过数和结果。
