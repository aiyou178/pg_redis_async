# 验收记录

当前入口先运行 [pgTAP SQL 契约](../tests/tap)，再运行真实 Redis、多连接与进程故障用例。测试使用私有 PostgreSQL 安装，兼容 PG15–19。下方分别记录本地 Linux 发布包验收、macOS 兼容验收及 PG18 历史场景覆盖；远端执行结果另见对应提交的 [CI](../.github/workflows/ci.yml)。

## 0.0.2 未发布修订 · 验证已暂停 · 2026-11-28

按要求停止后续验证，未完成 PostgreSQL 15–19 × arm64/amd64 矩阵。当前版本不能据此标记为完整验收通过。

停止前，`ea7801cc1f71eb98b4e65e7fc98dee7b9e7e5b1d` 的 PG18.7 / Linux arm64 解包 DEB 已通过 117 条 pgTAP 契约、10 条离线二进制/SQL 升级断言及 13 组真实双 Redis 场景。随后 `f89b417` 增加了空闲 sender 驱动连接池维护，以及无新入队时的空闲回收用例；该修订尚未执行验证。amd64 和其余 PostgreSQL major 的本轮结果不作完成声明。下方 0.0.1 记录是历史证据，不覆盖当前源码。

## Linux 0.0.1 发布包验收 · 2026-11-28

在本机 Docker 中使用 Ubuntu 24.04、LLVM/Clang 18、Rust 1.99.1 和 pgrx/cargo-pgrx 0.20.1，分别构建 PG15–19 的 Linux arm64 与 amd64 产物。arm64 原生运行，amd64 通过本地 Rosetta 模拟运行。编译源码固定在 `1e587b33f4a1457274360aee5995543cbcc5750f`；之后的发布提交仅修正 Actions 附件下载目录及更新验收记录，扩展源码、SQL、依赖和打包脚本保持一致。

| PostgreSQL | arm64 原生 | amd64 模拟 |
| --- | --- | --- |
| 15.20 | release / Clippy / 83 条 pgTAP / 12 组服务验收通过 | release / Clippy / 83 条 pgTAP / 12 组服务验收通过 |
| 16.16 | release / Clippy / 83 条 pgTAP / 12 组服务验收通过 | release / Clippy / 83 条 pgTAP / 12 组服务验收通过 |
| 17.12 | release / Clippy / 83 条 pgTAP / 12 组服务验收通过 | release / Clippy / 83 条 pgTAP / 12 组服务验收通过 |
| 18.7 | release / Clippy / 83 条 pgTAP / 12 组服务验收通过 | release / Clippy / 83 条 pgTAP / 12 组服务验收通过 |
| 19.0 | release / Clippy / 83 条 pgTAP / 12 组服务验收通过 | release / Clippy / 83 条 pgTAP / 12 组服务验收通过 |

每组均先生成完整 target bundle，再从 bundle 构建扩展，用仓库的 `scripts/package.sh` 生成 DEB、二进制 tar.gz、BUILD.json 和 SHA256SUMS。测试直接加载 DEB 解包内容，使用一次性 PostgreSQL、两个独立 Redis 8.12.0 主机和故障代理。另通过 Rust/Python 格式检查、安装器五组兼容性测试。

十组均已执行回滚与 savepoint、乱序提交、单目标故障及空闲恢复、丢回复与迟到请求、TLS/身份校验、RLS 与 sender 权限、配额、SIGKILL/重启、逻辑恢复、多数据库调度、隔离旧主后的物理提升和卸载验收。每组的 83 条 SQL 断言及 12 组服务用例是重复的平台验证，不扩充下方 A01–A30 的场景分支；原有“部分”缺口仍保留。

本轮对应的远端 Actions 矩阵因账户计费限制未启动；这里记录的是本地 Linux 容器中的已执行结果，不表示远端 CI 成功。发布附件格式与 Actions 一致。

## PG15–19 本机兼容验收 · 2026-11-27

在 macOS arm64、Rust 1.99.1、pgrx/cargo-pgrx 0.20.1 上分别构建并加载对应 major 的产物。PG15、16、17、19 由官方源码构建，启用 PostgreSQL 原生断言；PG18 使用本机 Homebrew 安装。pgTAP 为 1.3.4，按各 major 分别生成测试 SQL，使用 Perl 标准 `prove` 执行。

| PostgreSQL | release 构建 | Clippy `-D warnings` | pgTAP | 真实服务 |
| --- | --- | --- | --- | --- |
| 15.20 | 通过 | 通过 | 83 条通过 | 12 组通过 |
| 16.16 | 通过 | 通过 | 83 条通过 | 12 组通过 |
| 17.12 | 通过 | 通过 | 83 条通过 | 12 组通过 |
| 18.7 | 通过 | 通过 | 83 条通过 | 12 组通过 |
| 19.0 | 通过 | 通过 | 83 条通过 | 12 组通过 |

各组均使用一次性 PostgreSQL、两个独立 Redis 8.12.0 主机和受控代理。除原有故障用例外，真实 sender 投影还验证了 `current_user`、`session_user`、session authorization GUC 均为 `redis_async_sender`，`is_superuser=off`；尝试把 role 或 session authorization 改成管理员时投影失败，Redis 无越权写入。PG15/16 的受限上下文按每笔 SQL 事务的作用域管理；原生断言构建中的正常投递、SQL 超时和被拒提权场景均通过。

另已单独验证 PG18 的 `--sql-only` 入口，不启动 Docker/Redis；安装器的五组版本/major/架构兼容性检查，以及 Rust/Python 格式、actionlint、shellcheck 和文档链接检查通过。

这些是本机 macOS arm64 的已执行结果，不能外推到 Linux 包；Linux DEB/压缩包的十组合本地验收另见上方记录。

## PG18 历史本地验收 · 2026-11-27

在 macOS 27.2.1 arm64 上，用 Rust 1.99.1、pgrx/cargo-pgrx 0.20.1 和标准 PostgreSQL 18.7 构建并重新验收了 `0.0.1` 优化版本。加载该包的真实服务测试 **12 组全部通过**。这是一次本地功能和故障验收，不是吞吐认证或 Linux 发布证明。

- PostgreSQL：临时 `initdb`，仅独占 Unix socket，logged 表；开启 prepared transactions 以测试主动拒绝。物理提升用例通过 `pg_basebackup -R` 创建独立备库，等待 WAL replay 到指定 LSN，确认旧主退出后才提升。
- Redis：两个不同主机名和网络身份的 arm64 容器，Redis 8.12.0，镜像 ID `sha256:5af80107c1eeecb484a2269b80a26d12bfa6521787da4663bd9f19f60a163483`。断言不同 `run_id`。A 使用私有 CA、校验服务名、独立密码和 DB 2；B 使用独立密码、显式明文、DB 3 和可控 RESP 代理。额外 DB 6/7 用于替换与隔离用例。无 AOF/RDB，默认 noeviction。测试使用独占账号，不证明生产 ACL 已配置正确。
- release 产物指纹：`pg_redis_async.dylib` SHA-256 `cd9c8ce9aaf872a8d4afcc0081dc959abc0078e35425cde6161bf933095ff8c0`；安装 SQL SHA-256 `e704eaa300f530d72ba1e6196b402cc189a2aa69782f4fa539d3e222fd367566`。未安装到运行中的服务、未发布二进制。
- 在本机运行 `cargo pgrx package --bundle-generate` 生成 macOS arm64 的完整 PG18 bundle，并用 `cargo pgrx package --bundle` 独立组包。该检查验证此平台的构建流程，不能代替 Linux 包验收。
- 复现步骤见 [README](../README.md)。[主夹具](../tests/integration.py) 负责创建/清理实例并执行断言；[故障代理](../tests/proxy.py) 在具体 Redis 请求或回复边界停住一条连接。另有[投影与权限](../tests/boundaries.py)、[服务身份和 fence](../tests/identities.py)、[配额与崩溃](../tests/cases.py)、[多库与主备](../tests/topology.py)用例。

下表按[规格矩阵](design/pg_redis_async.md#132-功能与故障)记录观测。“部分”表示该行仍有未覆盖分支；不把相近用例折算成整行通过。

| ID | 结果 | 观察或缺口 |
| --- | --- | --- |
| A01 | 通过 | 未加入 allowlist 时票保持 pending；模板即使被列名也无 sender，复制的数据库得到不同 fence 和控制作用域。 |
| A02 | 通过 | A-only 只改 A；业务 trigger 同事务双投，两端直接 GET 均正确；额外 DB 无串写。 |
| A03 | 部分 | 已拒绝改变 endpoint；错误服务名、AUTH、SELECT DB 各自失败，健康目标继续。未单独注入坏 CA 链。 |
| A04 | 通过 | 打开事务时另一连接查不到票；实际 INSERT + 双投 trigger 在回滚后均为 unknown，提交后的值落到两端。 |
| A05 | 部分 | 内层 RELEASE 后回滚外层 savepoint，已撤销票不发送；另测顶层回滚。未单列 RELEASE 后顶层回滚这一组合。 |
| A06 | 通过 | 大票先提交先确认，不掩盖小票；96 张同键旧版票与 1 张新版票逐张可查，最终 Redis 为新版。 |
| A07 | 通过 | B 断线，A 完成；两票等待返回 timeout，并分别列出 A applied/B pending。网络故障不消耗 poison 次数。 |
| A08 | 通过 | 恢复 B 后未写新业务数据，原票自行 applied，直接 GET 为最新状态。 |
| A09 | 部分 | 用不回 ServerHello 的 socket 令目标握手耗尽 deadline，A 同期可完成；两库争一个 slot 均有进展。未挂住 OS DNS 解析器。 |
| A10 | 通过 | 代理保留旧请求/回复期间提交新状态；重投后 Redis 为新值。另测删除以及绝对时间已过时删除。 |
| A11 | 通过 | Redis 已执行、回复被扣留时票仍 pending；重投确认，最终值正确。另验绝对/相对 TTL，不声称相对 TTL 重放不延长。 |
| A12 | 通过 | 迟到的旧写入、迟到的旧安装均不能覆盖较新 epoch；安装已执行但丢回复时，必须等后续连接接管才确认。 |
| A13 | 通过 | 同一受 fence 保护的 Lua 组内，第一条 SET 已生效，第二条 JSON.SET 遇到类型错误，整票未 applied；修复后同票成功。本版不发送 MULTI/EXEC。 |
| A14 | 部分 | SCRIPT FLUSH 后受控重载；非法计划、SQL deadline、模块类型错误与原票 dead/replay 已测；未在运行中禁用 Redis 模块。 |
| A15 | 通过 | 原连接内收票，同一登录角色换连接等待成功；空数组、同事务等待、REPEATABLE READ 明确报错。 |
| A16 | 通过 | pending/dead/retired/applied/unknown 可区分；单调时限与 statement_timeout 取消不会撤销已提交业务。 |
| A17 | 通过 | 已写目标不可达时 pause 无法确认；复通后新 fence 确认 quiescent，旧 token 被取代，停投时仍可入队。 |
| A18 | 部分 | 修改 B 引用的文件内容造成 AUTH 失败；恢复后同票成功，A epoch 不变。未演练在线替换整条 CA 链。 |
| A19 | 通过 | 同名换 endpoint 被拒；暂停并退休旧票后，使用同地址的新名称、新 fence 和新票回填；旧票仍为 retired。 |
| A20 | 部分 | 在 Redis 已执行、PG 未确认时终止 sender；另发 SIGKILL 触发真实 PG crash recovery，原票仍 pending，完整重启后自行完成。未枚举每条 ACK 指令前后的独立 crash 点。 |
| A21 | 部分 | 持久 stopped 跨 PG 重启、生效后显式 start、单 slot 多库公平和独立数据库销毁已测。未单独杀死 launcher 进程。 |
| A22 | 通过 | 备库 recovery 期间无 launcher/sender；先停止并核实旧主，再提升，新主消化已 replay 的票。没有运行双主争写。 |
| A23 | 部分 | 删除 Redis 业务键和元数据键后，旧 applied 不回退；缺 fence 拒写，用新目标重新投影恢复。未做两端不同时间点的 PITR 对账。 |
| A24 | 部分 | 6 个并发连接竞争目标 8 行硬配额；仅接受 8 笔，拒绝报 `53000`；另测批量和 savepoint。未做长时间全库字节配额压力测试。 |
| A25 | 部分 | 在临时库把 retired 票移到保留窗外，由 sender 的清理轮次删除，原票读回 unknown。未压测持续清理和长等待的成本。 |
| A26 | 部分 | trigger 使用 session_user 归属；跨主体拒读；pg_monitor 可查聚合而不能查原表；受限投影服从 RLS。未穷举所有对象遮蔽与权限配置。 |
| A27 | 部分 | 消费者自行创建 trigger/投影，修改版本保留旧语义；保留前缀与改写已注册函数体会被拒。未做大规模分页回填负载。 |
| A28 | 通过 | 在启用 2PC 的库中，有存活入队的 PREPARE 显式失败，后续正常事务可用。 |
| A29 | 部分 | 活动期 DROP EXTENSION 被拒；停机、移出 allowlist、确认后可正常卸载；首版没有真实的升级来源版本。 |
| A30 | 通过 | 并发观察 97 张票从 active 移入 terminal，不出现假 unknown；pg_dump/pg_restore 后没有旧票，新库为 paused，目标未启用。 |

Linux amd64/arm64 构建及服务测试已写入 [CI](../.github/workflows/ci.yml)，上方记录了十组合本地执行结果；远端执行状态仍以对应提交的 GitHub Checks 为准。生产 ACL、CA 轮换、真实业务负载下的 p95/p99、WAL/bloat 和大规模恢复吞吐仍需单独验收。
