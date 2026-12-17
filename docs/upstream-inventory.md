# Apache Hive 4.2.1 官方源码测试资产清单

此清单覆盖固定 Apache Hive 源码归档的**全部目录和文件**，用于审计兼容性工作的上游范围。它不执行测试，也不把文件数量当作测试用例数量。

固定输入：

```text
repository: apache/hive
revision:   5399e73aade192795d867ae6be9c6423068024f6
archive:    target/upstream/hive.tar.gz
SHA256:     7cb48ffc2f6d664e2956e7cad147512b172050890f0b1f9c908cc8ed7bc4654b
```

工具只读取本地归档，不下载、不联网、不解包到文件系统。归档 SHA256 和根目录必须匹配固定基线；还会检查 gzip CRC/trailer、重复路径、绝对路径和路径穿越。固定摘要识别的是本次获准使用的归档字节，不代替 Git 签名或独立的发行签名验证。

## 重跑与完整性验证

在 `hive-rust` 目录执行：

```powershell
python tools/upstream-inventory.py --archive target/upstream/hive.tar.gz
python tools/upstream-inventory.py --archive target/upstream/hive.tar.gz --check
python -m unittest discover -s tests -p test_upstream_inventory.py -v
```

生成结果：

- `compat/4.2.1/upstream/inventory.json`：提交到仓库的摘要，包含归档身份、完整计数、分类规则、所有顶层目录及最近祖先 POM 分组、所有 POM 声明的 module 路径、详情文件摘要和重跑命令。
- `target/upstream/inventory.jsonl`：每个归档路径一条记录，按路径排序；记录类型、mode、大小、分类，常规文件记录原始内容 SHA256，链接只记录 link target，不跟随链接。此详情约 5.5 MB，置于 `target`，可离线重建。

`--check` 重新读取归档、重新计算每个常规文件 SHA256，并逐字节比较两个输出；任一输出缺失或改变均失败且不修改输出。不加入生成时间，因此同一输入重复运行可产生相同字节。归档包含的每个常规文件都会出现在详情中，即使不属于下面任何测试候选类别。

## 固定基线的实际结果

| 范围 | 文件/资产数量 |
| --- | ---: |
| 全部归档条目 | 24,279 |
| 目录 | 2,437 |
| 常规文件 | 21,842 |
| Java 源码 | 8,323 |
| Java 测试源码候选的并集 | 1,831 |
| 位于 test/tests/testsrc 目录内的 Java 源码 | 1,823 |
| 名称符合测试习惯的 Java 源码候选 | 1,550 |
| 所有 `*.q` | 5,230 |
| `.q.out` 及其后缀变体 | 5,267 |
| 额外的 `.q.disabled.out` 变体 | 1 |
| 所有其他 `.q.` 变体，包含 disabled 输入与输出 | 2 |
| 更广义的 `.out` 输出文件候选 | 5,408 |
| 配置文件候选 | 333 |
| `pom.xml` | 78 |
| POM 声明的唯一 module 路径 | 77 |

所有常规文件原始内容合计 314,311,273 字节；所有内容都参与逐文件摘要。77 个声明 module 路径的 `pom.xml` 均存在，78 个 POM 全部可以解析。汇总包含 45 个顶层文件组（含根目录文件组），以及 78 个最近祖先 POM 分组，覆盖整个源码树。

查询资产没有限制在 `ql`：

| 顶层目录 | `*.q` | `.q.out` 及后缀变体 |
| --- | ---: | ---: |
| accumulo-handler | 7 | 6 |
| contrib | 31 | 31 |
| hbase-handler | 36 | 36 |
| iceberg | 166 | 170 |
| itests | 59 | 59 |
| kudu-handler | 3 | 3 |
| ql | 4,928 | 4,962 |

因此只扫描 `ql` 会漏掉 302 个 `.q` 输入和 305 个 `.q.out` 输出变体。额外 disabled 输出为 `ql/src/test/results/clientnegative/dyn_part_empty.q.disabled.out`，单独分类，避免将其算成普通 `.q.out`。

## 计数边界

Java 候选规则是目录规则与命名规则的并集：Java 文件位于任意 `test`、`tests`、`testsrc` 祖先目录，或文件名符合 `Test*.java`、`*Test.java`、`*Tests.java`、`*TestCase.java`、`*IT.java`。这会包含工具类、基类和 fixture；单个文件也可能包含多个测试方法或大量参数化实例。它不是 JUnit 测试发现结果。完整详情仍记录其他所有 Java 源码，后续可基于上游 runner 补充更精确的运行映射。

查询规则按文件名判断：所有以 `.q` 结尾的文件都是输入候选；`.q.out` 和追加点、下划线、连字符后缀的文件是预期输出候选；其他包含 `.q.` 的文件另列为变体，并标注其中的输出。没有根据目录、引擎、正负例、是否禁用或 Hive Rust 当前支持程度过滤任何查询资产。输入与输出不保证一一配对，一个查询可能在多个引擎、配置或 runner 中重复执行。

配置候选包括 XML、properties、conf、cfg、ini、YAML、JSON、qv、template 扩展名，或处于 `conf`、`config`、`configs` 目录中的任何文件。这个范围包括构建及非测试配置；其他 Java 配置源码和脚本也存在于完整详情，不会因未命中该启发式分类而漏出清单。

所有 `pom.xml` 都被记录，并读取普通及 profile 下的 module 声明；不执行 Maven、不激活 profile、不宣称每个 POM 都是实际启用的构建模块。按最近祖先 POM 分组用于定位范围，不能代替 Maven reactor 的运行结果。

各类别允许重叠，不应相加得到“总测试数”。本清单证明固定归档的资产覆盖和内容完整性；实际迁移覆盖率还需逐项记录 runner、启用配置、执行结果及跳过理由，不能由此清单推导“官方测试已经全部通过”。

七项离线单测覆盖非 ql 查询和变体、配置、嵌套/profile module、损坏 POM、链接不跟随、SHA 不匹配、重复/穿越路径、错误 revision 根目录、gzip trailer 损坏、结果可重复和详情篡改检测。
