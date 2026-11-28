# pg_redis_async 第一版设计规格

状态：**V1 契约，0.0.2 未发布修订（首发 0.0.1）**。日期：2026-11-28。项目：PGRedisAsync。

本文规定设计与验收要求。当前源码的安装步骤、SQL 约束与运维流程见 [README](../../README.md)；验收矩阵是发布判据，不代表通过结果。

本文只描述 PGRedisAsync 扩展本身的接口、持久化队列、后台投递、故障语义与验收边界。消费者项目的表、业务路由、缓存键和部署方式不属于本文，读者不需要了解任何特定消费者即可评审本规格。

实现支持标准 PostgreSQL **15–19** 和 `pgrx 0.20.1`；各 major 基线为 **15.10 / 16.6 / 17.2 / 18.7 / 19.0**，优先使用当前 minor。PG15–17 基线位于已撤回的 ABI 破坏版本之后。每个 major / CPU 架构独立构建和打包，安装器拒绝不匹配的库。采用自有 logged outbox，逐票查证；同库可注册多个独立 Redis 目标，不依赖特定 PostgreSQL 镜像或附加队列插件。

标记约定：**契约**是本版要求保持的外部语义；**建议默认值**需要实测调整；**待决定/验证**必须在实现或发布前闭环，不能据此宣称能力已具备。

## 1. 目的、边界与保证

`pg_redis_async` 是面向 **PostgreSQL 15–19（各 major 基线见上） / `pgrx 0.20.1`（Rust 1.99.1+）** 的通用扩展，不强依赖其他第三方队列扩展。业务事务把“某个逻辑对象需要刷新”写入同库的 logged outbox；PostgreSQL 原生后台进程在提交后读取最新已提交数据，向一个或多个显式配置、彼此独立的 Redis 目标投递，并保存每个目标的精确回执。业务进程无需另起 Python、Rust 服务或其他应用 worker。直接在现有业务数据库安装扩展，无需单独建立投递数据库；outbox 与源表同库。launcher 只使用现有 `postgres` 维护库发现 allowlist，不把工作搬到维护库。Redis 逻辑 DB 默认为 0，也无需专门新建 DB；前缀/fence 隔离仍不可省。

PG15/16 的原生 BGW API 不提供 NOLOGIN 连接绕过标志：sender 只在连接初始化期间使用原生初始身份，随后立即执行会话身份降权；每笔后续 SQL 事务均使用 security-restricted 上下文，事务边界恢复原生上下文。任何投影或消费者 SQL 都在降权后执行；禁止通过 SET/RESET ROLE、SESSION AUTHORIZATION 恢复初始身份。PG17–19 使用原生 NOLOGIN 连接标志。所有 major 的真实服务用例均须验证 current_user、session_user、会话授权 GUC 和非超级用户状态，并尝试被禁止的提权。

### 1.1 责任划分

| 扩展负责 | 消费者与运维负责 |
| --- | --- |
| 目标连接、TLS、凭据引用、事务性入队、投递调度、重试、回执、死信、后台进程及其观测 | 业务表、DML 触发器、路由表、SQL 投影函数、命名脚本的业务内容、数据回填与比对 |
| 通用注册、权限边界和操作计划校验 | 业务键空间、TTL、依赖对象展开、唯一写入者、读路径与上线门禁 |
| 在单个数据库内维护各目标的独立投递状态 | 数据库和 Redis 部署、主机隔离、旧主 fencing、备份恢复与容量规划 |

具体消费者项目的业务触发器、路由、迁移工具、唯一业务写入者、鉴权读路径和上线策略由消费者自行管理。扩展不包含这些对象，也不自动发现业务表、创建业务触发器或向所有已启用目标广播。

### 1.2 对外保证及限制

1. **同事务持久化**：业务修改与该事务内入队的全部 outbox 行一起提交或回滚。入队出错使所在 SQL 语句失败；消费者不得吞掉错误后仍声称已安排同步。
2. **提交不等网络**：业务 DML、入队及提交回调不连接 Redis、不等待 Redis 回应；仍需承担 PostgreSQL 本地 WAL、锁、约束和容量检查开销。
3. **至少一次尝试，幂等状态刷新**：网络与两端提交无法组成分布式原子事务。丢回复或确认前崩溃会重复执行；不保证 exactly-once。
4. **逐目标隔离**：A 的成功不代表 B 成功；B 断线、暂停或死信不应阻塞 A 的网络调度。共享 PG CPU、WAL、磁盘与连接预算仍是共同资源，不能承诺完全性能隔离。
5. **最终收敛有前提**：源事务已提交、目标可用、投影有效、未暂停、容量足够且允许重试时，刷新最终趋向最新已提交状态。没有跨目标同时可见或全局提交顺序保证。
6. **回执是历史证据**：`applied` 表示该目标上的操作收到成功回复，且确认状态已在 PG 提交；不证明 Redis 当前仍保留该值，不代表 Redis AOF/副本已经持久化，也不使异步缓存成为鉴权权威。
7. V1 面向独立可写 Redis endpoint。Redis Cluster/Sentinel 拓扑发现、自动读切换、自动目标替代、Redis 到 PG 的通用回写、任意事件流/计数器，以及跨数据库 fan-out 不在范围内。

## 2. 术语、队列选型与持久化模型

- **target**：本 PostgreSQL 数据库内唯一的目标名，绑定一个 Redis endpoint/DB 和安全策略。
- **projector**：消费者注册的、版本化 SQL 函数；将逻辑标识映射为当前状态的 Redis 操作计划。
- **logical_key**：消费者定义的对象标识，允许表示单个对象或一项明确的失效请求；不是任意 SQL 或 Redis 命令。
- **receipt**：精确二元组 `(target text, seq bigint)`，必须在产生它的数据库内解释。
- **batch**：某目标一次选择的有界、已提交回执集合；不是序号区间。

### 2.1 队列底座选型：为什么不依赖 `pgmq 1.13.1` 等现成队列插件

V1 使用标准 PostgreSQL 的 logged 表和原生后台进程。`pgmq` 是可单独安装的候选扩展，不假定某种镜像预装它或其配套组件。以下比较基于 `pgmq v1.13.1` 上游 SQL 源码。

| 评审维度 | `pgmq 1.13.1` 源码所示能力 | 对 `pg_redis_async` 的影响 |
| --- | --- | --- |
| 消费模型与写放大 | `pgmq.read()` 使用 `FOR UPDATE SKIP LOCKED` + `UPDATE vt, read_ct` 面向多竞争消费者；`pgmq.archive()` 执行 `DELETE q_ + INSERT a_` | 本扩展每库至多 1 个活动 sender、每目标至多 1 个 in-flight batch，不需要竞争消费者锁与 `vt` 租约。该读/归档流程多一次可见性租约更新；外置回执账本还须与归档同提交。实际 WAL/空间成本须实测 |
| 状态机与精确回执 | 仅分活跃表 `q_<t>` 与归档表 `a_<t>`；`archive()` 原样拷贝列，无法原生区分 `applied`、`dead`、`retired` 或错误类别 | 无法直接表达回执状态机；外建账本表会引入双写与双真相源一致性维护，复杂度反而高于单扩展内建 |
| 失败计数分离 | `pgmq.read()` 每次读取都无条件递增 `read_ct` | 与契约冲突：网络断线、`execution_uncertain`、`NOSCRIPT` 重载和 worker 崩溃不得消耗每行 poison 预算 |
| 死信与原票重放 | 无原生 DLQ 与同票重放；`msg_id` 为 `GENERATED ALWAYS AS IDENTITY`，无法通过 `pgmq.send()` 以原票号重放 | 难以直接满足“原 `(target, seq)` 标 `dead`、修复后原票重置为 `pending`”契约 |
| 唤醒机制 | `pgmq.enable_notify_insert` 在触发器中 `UPDATE pgmq.notify_insert_throttle` 并调用 `PG_NOTIFY` | 并发入队争用单行节流锁；且 PG 原生 BackgroundWorker 依赖共享内存 `SetLatch` 唤醒，不能直接用 `PG_NOTIFY` 驱动 `WaitLatch` |
| 保留清理与分区 | `a_<t>` 默认永久保留；分区自动淘汰依赖 `pg_partman` | 在标准 PostgreSQL 上，清理、保留窗口与到期边界仍须完全自建 |
| 硬配额与统计 | 无入队硬配额；`pgmq.metrics()` 对 `q_<t>` 执行全表 `count(*)/min/max`；建队列会向 `pg_monitor` 授予列级 `SELECT` | 仍须自建无锁瓶颈配额与低开销聚合观测，并需额外观照 `pgmq` 的权限暴露面 |
| 目标退休与扩展耦合 | `pgmq.drop_queue` 直接 `DROP TABLE` 删除队列与归档；`requires = 'pgmq'` 形成强扩展依赖 | 退休目标需保留保留期内的历史回执；且通用扩展在标准 PostgreSQL 环境部署时会被迫额外安装并同步升级 `pgmq` |

**选型决定**：V1 **不依赖 `pgmq`（也不依赖 `pg_cron`/`wal2json`）**。本扩展的复杂度集中在单 sender 精确回执状态机、网络与 poison 重试隔离、共享内存唤醒、有界配额和 Redis 会话 fencing，这些均无法由 `pgmq` 代劳；而基础 logged 队列 SQL 本身很小。本版反而**吸收了 `pgmq`“活跃队列与终态归档分离”的核心优点**，将自建存储精简为极小的活跃表与窄行终态表，同时取消不必要的落盘处理租约、热索引和逐行墓碑表。

**后续复用插件的准入门槛**：如果未来要把队列底座替换为其他 PostgreSQL 扩展，必须先做版本锁定与所有受支持 PostgreSQL major 的真实验证，且同时满足：① 入队与业务 DML 同一 logged 事务，savepoint/回滚与本扩展一致；② 能保留并重放原 `(target, seq)`，支持 `pending/retry/dead/applied/retired` 的精确状态与单快照查票；③ 不把多目标调度、目标 backoff、投影版本和回执账本拆成无法原子协调的双写；④ 不引入单行通知/租约锁或无界归档扫描；⑤ 能在扩展升级、备份恢复、权限隔离和目标退休时维持本文契约。任何插件只满足“把消息存进 PG”而不满足精确回执、原票重放和故障语义，都不能作为 V1 的隐式依赖；重新评估必须更新 O4/O6 并新增对等验收矩阵。

### 2.2 持久化逻辑模型

`redis_async` schema 由扩展拥有。下表是逻辑模型，不是可直接执行的建表脚本。

| 对象 | 必需字段与约束 |
| --- | --- |
| `target` | `name` 主键；不可变 endpoint 身份；host、port、DB、TLS 策略；凭据引用；`enabled`；配置 generation、控制请求与完成状态；创建/退休时间；`oldest_retained_terminal_at` 等清理诊断元数据（仅用于观测，绝不是序号水位） |
| `projector_version` / `script` | 名称与不可变版本、函数 OID/签名或脚本内容摘要、所需 Redis 能力、允许调用的注册脚本版本列表、激活状态；不能删除仍被 `outbox_active` 引用的版本 |
| `projector_policy` | 与投影名称绑定的可变运维策略：准入角色 `allowed_roles`、允许目标 `allowed_targets`、键前缀 `key_prefixes`、单票操作预算；新增目标主机无需伪造新投影版本 |
| `outbox_active` | **活跃队列表**（仅存 `pending`、`retry`、`dead`，稳态近空小表）。主键 `(target, seq)`；FK 到 target 与投影版本；数据库级 `BIGINT GENERATED ALWAYS AS IDENTITY` 序列且禁止 CYCLE/重置；`owner_role oid`、逻辑键、状态、创建/下次重试/最近尝试时间、确定事件失败计数 `event_attempts`、累计尝试计数、脱敏错误类别。**不落盘处理租约 generation，也不维护按事务号的热索引** |
| `receipt_terminal` | **终态回执窄表**（仅存 `applied`、`retired`）。主键 `(target, seq)`；仅保留 `state`、`owner_role oid`、`terminal_at`、`reason_code`，**不保存 `logical_key`、参数或 payload**；供提交后 `wait_synced` 与审计在保留窗口内查询，并按 `terminal_at` 有界清理 |
| `dead_letter` | `outbox_active WHERE state = 'dead'` 的受限视图，不另复制一份业务 payload；保留原回执、投影版本、目标及脱敏错误类别 |
| `database_control` | 本库投递期望状态（`active` / `paused` / `stopped`）、控制 generation、配额和 worker 角色；与目标开关分离 |

`allowed_targets` 只表示“该调用者/投影可以使用哪些目标”的授权边界，不是广播路由，也不会使一次 `enqueue` 自动复制到列表中的所有目标；消费者必须为每个目标显式入队。
授权策略的变更只影响之后的入队与管理操作，不会静默删除或改写已经入队的工作；已有行仍按其固定的 `projector_version` 和目标配置处理，目标退休另走 §7 的显式流程。

核心索引精简为三组：① `outbox_active` 部分索引 `(target, next_attempt_at, seq) WHERE state IN ('pending', 'retry')`（就绪扫描）；② `outbox_active` 部分索引 `(target, seq) WHERE state = 'dead'`（死信查看与重放）；③ `receipt_terminal` 清理索引 `(state, terminal_at)`（或按时间范围分区，见 O4）。`seq` 只作唯一 ticket 和扫描择优字段，不是提交时间、WAL 位置、消费水位或“此前已全部完成”的屏障。

本版取消独立的逐票 `receipt_expiry` 墓碑表：终态行按保留窗口批量清理，额外墓碑会产生重复的磁盘、WAL 与清理开销。清理后不再声称能够证明某个单独序号已过期，因为序号分配不是提交顺序，终态行也可能乱序落盘；`receipt_status` 只返回 `unknown`，不用序号范围推断历史。

所有队列、回执和控制表均为 logged 表；不使用 UNLOGGED/TEMP 表或仅内存队列替代。PG crash recovery、物理复制和 PITR 按 PostgreSQL 自身持久性设置工作：例如 `synchronous_commit=off` 或异步副本提升可能丢失已向客户端返回的事务，扩展不提高这些设置的保证。对于 `pg_dump` 逻辑备份，仅配置元数据表（`target`、`projector_*`、`script`、`database_control`）可按规范参与 `pg_extension_config_dump`，且逻辑恢复到新库时必须保持投递停用且不在 launcher allowlist；`outbox_active` 与 `receipt_terminal` 不作为跨库有效回执迁移。

## 3. 每数据库的目标配置

### 3.1 显式目标与连接身份

每个数据库显式创建零个或多个目标。`default` 也只是普通名称，必须创建；没有隐式 localhost、全局 host、匿名认证或“另一个健康目标”回退。未知目标在入队/配置时返回错误；TLS、DNS、认证或 SELECT DB 失败只使该目标不可用。

目标配置至少包括：

| 字段 | 契约 |
| --- | --- |
| `name` | 数据库内稳定、受长度/字符集限制的名称；退休后保留名称墓碑，不复用给另一个 keyspace |
| `redis_host`, `redis_port`, `redis_db` | host 必填、端口 1–65535、DB 非负；实际 DB 是否受支持由目标握手确认。每次重连都认证并选择指定 DB |
| `tls_mode` | `verify_full` 或显式 `disabled`；默认建议 `verify_full`，不提供跳过证书验证模式 |
| `tls_server_name`, `ca_ref` | TLS 校验期望名称默认取 host；校验 CA 链及主机名/IP SAN，发送适用的 SNI。引用无效即失败；证书/CA 材料同样不得嵌入业务事件 |
| `credentials_ref` | 引用受保护凭据文件中的 ACL username/password 或经审核的同类材料；NULL 明确表示无 AUTH，仅管理员可选，不因认证失败改用 NULL |
| `min_pool_size`, `max_pool_size` | 每目标独立物理连接池的最小空闲/最大总连接数，默认 1/1；`0 <= min <= max <= 32` 且 max≥1；不跨目标、数据库、凭据 generation 共池 |
| `enabled` | 创建时 false；只控制发送，false 时仍可入队。与消费者是否继续产生该目标的路由无关 |

每目标使用 bb8 0.9.1 管理独立连接池、认证状态、DB、TLS 会话、pipeline、deadline 与 backoff。不得跨目标共用 SELECT 过的 socket。不同目标可指向不同主机，或同主机不同 DB；禁止把同一物理 keyspace 的别名当独立目标并发写入。扩展只能校验配置中的明显重复，DNS 别名/代理后的实际重叠由运维确认。

Redis 版本兼容范围随 redis-rs 1.8.0 客户端，扩展不设置最低服务器版本门槛。使用者必须核对实际 server 的命令、模块及 ACL；客户端能连接不代表投影所需命令存在。握手验证 AUTH（配置时）、SELECT、CONFIG GET maxmemory-policy、EVAL fence 与 SCRIPT LOAD，借用时校验持久 fence；投影声明的 required_capabilities 用 COMMAND INFO 检查。按计划使用 SET/DEL/PEXPIREAT/PERSIST/JSON.SET 等命令。8.12.0 仅为已验收的 Redis 版本，不是最低要求。客户端上游的 Cluster/Sentinel 能力不代表本扩展提供相应发现或路由。

### 3.2 配置修改、暂停与轮换

- endpoint 身份（host/port/DB、TLS 模式和期望服务身份）创建后固定。`configure_target` 遇到已存在且身份不同的名称必须拒绝，即使当前没有 pending 行；绝不能把旧回执悄悄重定向。
- `set_target_pool(target,min_pool_size,max_pool_size)` 仅管理员可调用，同事务提交且支持回滚/savepoint。相同数值不变更 generation；改变数值使目标 generation 递增，旧池关闭，未确认 batch 保留重试，新池取得新 epoch。它不替换 endpoint 身份，也不是 quiescent 屏障。
- 凭据或 CA 轮换仅适用于同一服务身份。管理员提交新引用/加载新文件 generation 后，仅该目标停止取新 batch、排空或中止旧连接、重连验证。此前无法确认的 batch 保留待重试；不标记成功、不把所有行转成 dead。
- `set_enabled(false)` 在提交后生效，阻止该目标取新 batch。已投递的 batch 可能仍在完成；它不是立即停止 Redis 写入的屏障。
- 需要切换写入者时，提交暂停请求后调用 `wait_quiescent` 等待具体控制 generation。只有本地无 in-flight 且旧会话已排空/隔离，才能返回 quiescent；单纯关闭客户端 socket 不足以证明服务端不再执行旧命令，见 §5.4。
- 若目标不可达且无法建立旧会话隔离，quiescent 只能继续等待/超时，不能冒充成功。需要强制切换时由运维提供有效的外部隔离；暂停请求本身不授予安全接管资格。
- 恢复 `enabled=true` 后扫描积压，不要求再有业务写入。暂停不删除 pending/dead/applied 行，不免除存储配额。
- 改 host/DB 或替换服务身份必须建新目标名，消费者订阅、回填、比对、切读，再移除旧路由并排空/明确退休旧工作。移除路由只影响未来入队。
- 同地址 Redis 被清空或被新实例替代也不是“已应用数据还在”：停止服务该缓存，做目标专项重建；若无法证明同一身份/隔离旧连接，使用新目标。扩展不扫描业务键或自动 FLUSHDB。

凭据文件建议通过 `pg_redis_async.credentials_file` 指定，由 PostgreSQL OS 用户持有，普通文件且权限 `0600`，部署时以原子替换方式更新。文件按引用名组织，不可覆盖 host/port/DB；缺失、格式错误或权限不符按目标报错。提供显式 reload 动作，按引用识别变更，只使使用已变引用的目标重连，读取新 generation；不把明文放进系统表、回执、异常、日志或指标。该文件不随 WAL 复制，所有可能提升节点需预先部署相同引用。

## 4. 入队、事务与唤醒

### 4.1 业务事务

消费者在业务 DML 的 AFTER trigger 或同一事务内显式调用 `enqueue(target, projector, logical_key)`，或批量调用 `enqueue_batch(target, projector, logical_keys)`，每个显式目标产生对应行。扩展不决定广播名单；消费者如需双目标，必须在同一业务事务里分别入队。任一调用失败时不能把另一目标的成功入队作为整个 fan-out 完成。

入队保存标识、投影版本和回执归属角色 `owner_role`，不保存 enqueue 时的业务快照或 Redis 写入 payload。`owner_role` 默认记录 `session_user`（使通过 `SECURITY DEFINER` 触发器入队的普通应用角色在跨池换连接后仍可等待自己的回执）；若消费者采用共享登录连接池并叠加 `SET ROLE` 做多租户隔离，租户级回执隔离由消费者入口负责，不在扩展内猜测业务租户身份。目标暂停时允许入队；未知/已退休目标、无权限、未注册投影或超过配额时明确报错。一个 logical key 可对应多个回执；V1 不在入队阶段合并，不会改变调用者得到的 ticket。

| 事务动作 | 可投递行和回执行为 |
| --- | --- |
| 顶层 COMMIT | 存活行与业务修改同时变成 worker 可见；之后可发送 |
| 顶层 ROLLBACK/异常中止 | 所有相关行消失；已经返回给客户端的 ticket 不是成功证据，事后查询为 unknown |
| SAVEPOINT 后入队再 ROLLBACK TO | 该子事务的行消失，之前存活行保留；释放 savepoint 不等于向 worker 提交 |
| 子事务成功、顶层回滚 | 同样不发送；不能把子事务释放当提交，顶层回滚撤销全部本地事务栈与未提交行 |
| 序号已分配后回滚 | 保留序号空洞，绝不据空洞判断进度或缺失事务 |
| PREPARE TRANSACTION | V1 通过 `pgrx 0.20.1` 的 原生 `XACT_EVENT_PRE_PREPARE` 回调 拒绝含本扩展入队/控制变更的两阶段提交，并明确报错；PREPARE 不是可投递的 COMMIT。若未来支持，需单独规定 COMMIT PREPARED 唤醒和权限 |

`transaction_receipts(targets)` 在**同一顶层事务、最后一次相关 DML 之后**返回本事务内产生且仍存活的全部 `(target, seq)`。实现通过 `pgrx::pg_sys` 注册原生事务/子事务回调，维护 **backend 本地事务栈**：仅在 `outbox_active` 插入成功后压入 `(target, seq, subxid)`；`CommitSub` 将子事务条目提升到父事务，`AbortSub` 只移除该子事务条目，顶层结束清空。该设计使事务内收票成为纯内存过滤操作，避免为事务归属维护热表二级索引写放大（PostgreSQL 写 DML 不在 parallel worker 执行，且事务栈按当前 backend 严格隔离）。`targets` 不允许 NULL/空，未知目标报错；返回结果按 target、seq 稳定排序。一个有效目标没有产生行时返回零项，调用者必须核对所需目标均有 ticket，不能把空集合解释为“该目标已同步”。后续 DML 或 savepoint rollback 会使提前收集的集合不完整/失效，必须重新收集。

应用只有收到 COMMIT 成功后才能进入等待；若 COMMIT 的客户端回复丢失，先按自己的业务事务幂等标识核实提交结果，不能由 `unknown` 回执推断回滚。目标名和 seq 在数据库间不唯一，连接池换连接时还必须固定原数据库与授权身份。

### 4.2 提交后提示与自主发现

backend 通过 `pgrx 0.20.1` 的 原生 `XACT_EVENT_COMMIT` 回调 仅在存在存活入队或控制变更时，经由 `pg_shmem_init!` 管理的共享内存状态发出廉价的 `SetLatch` 唤醒提示；回滚和子事务回滚不得触发发送。不采用 `pgmq` 式单行节流表 `UPDATE` + `PG_NOTIFY`，避免并发写入行锁争用并直接兼容 PG BackgroundWorker 的 `WaitLatch` 循环。通知允许重复、合并或丢失，不承载队列内容；worker 总是以 logged 表中已提交状态为准。

launcher 与 per-DB worker 在启动、崩溃重启、提升后和周期 sweep 时主动扫描。即使最后一次提交后没有任何新连接、新业务写入或唤醒通知，也能发现积压和到期重试。通知只优化延迟，其丢失不改变投递义务。

## 5. SQL 投影、投递与故障语义

### 5.1 当前状态投影与版本

每次开始尝试时，worker 用新的 READ COMMITTED 快照在短 SQL 事务中调用注册函数，读取**当次快照的最新已提交状态**；不复用源事务快照、长生命周期 REPEATABLE READ 快照或上次失败的序列化值。释放 SQL 快照/锁后再等待网络。投影与网络期间出现的新提交由后续事件覆盖；本规格不承诺发送瞬间数据与 PG 完全同步。

函数签名为 `fn(logical_key text, context jsonb) RETURNS jsonb`，STABLE、无业务写入/外部 I/O，运行在规定的 sender 角色和可信 search_path 下。context 只含 target、投影版本、当次 projection time 等非秘密元数据。消费者授予所需表/函数 SELECT/EXECUTE，RLS 行为必须显式定义并测试；不得默认用 superuser 绕过。

投影版本在 enqueue 时固定，重试时仍用该版本的逻辑读取最新数据。**不可变执行契约**（函数签名、所需能力、允许调用的注册脚本版本）固定在 `projector_version` 上；**可变运维授权策略**（`allowed_roles`、`allowed_targets`、`key_prefixes`、预算）保存在 `projector_policy` 中，允许管理员在不伪造新投影版本的前提下为新增目标主机授权。注册新版本不会篡改已排队语义；可兼容迁移源 schema 后排空旧版，或通过显式迁移程序重排工作。禁止静默替换函数体/脚本内容：消费者迁移必须保持已引用版本可运行；缺失对象/不兼容 schema 是明确的投影错误。

操作计划必须有界且通过结构、命令、键前缀、脚本版本和大小校验。V1 计划形态示意：

```json
{
  "operations": [
    {"kind": "set", "key": "demo:product:42", "value": "{\"name\":\"tea\"}",
     "expiry": {"kind": "none"}}
  ]
}
```

允许的语义原语为：字符串权威替换 SET、JSON 根文档权威替换 JSON.SET、明确键集合 DEL、值与 TTL 的原子组合、注册命名脚本。JSON/HEXPIRE 等命令能力仅在使用它的投影要求时启用，不要求所有 Redis 安装模块；缺少能力使该投影/目标失败，不退回不等价操作。Redis 版本兼容与目标命令验证见 §3.1。

没有源对象时应返回明确 DEL/负值计划，不能把 SQL NULL 当“同步成功”；空计划仅可用显式 `{"operations":[],"noop":true}` 表示经投影验证无需写入，回执记录 noop 原因。相同 identity 的刷新应为可重复替换/删除；不接受 INCR、LPUSH、发消息等不可重复事件。命名脚本也须满足重试安全，注册并不自动证明幂等。

TTL 必须显式为 none/PERSIST、绝对到期时间，或经业务批准可在每次刷新延长的相对 TTL。绝对到期已过则删除/返回负状态，不能重放旧正值。重试应重新判断当前过期、撤销和删除状态。消费者拥有的时间型状态若会在无新 DML 时改变，必须用 Redis 到期时间或消费者明确安排的刷新机制覆盖；扩展不自动推导业务时钟事件。

V1 单次计划有界；超过上限返回明确错误，不能截断后标 applied。跨大量子对象的依赖展开由消费者分页、持久化游标、入队各 identity，并在自身定义的父任务层聚合回执；V1 不内置消费者的父子关系，也不把“第一页已发送”当整个展开完成。

连接池 min 指尽力维持的空闲连接数，max 包含借出连接。即使 min=0，活跃目标也先完成一次 fenced 连接。超出 min 的空闲连接 60 秒后可回收，5 秒检查一次；网络不可用时不能保证 min。借用/校验/执行共享 2 秒 command 截止时间，物理握手各受 2 秒 connect 限制；不会在业务线程建立池。池 owner 销毁时先关闭生命周期标志并 abort 所有已登记 driver；迟到的新连接也必须丢弃。总配置上限为每库 16×32 个 Redis socket，另计 PostgreSQL 自身连接及临时连接拆除延迟，不得据此当吞吐承诺。

### 5.2 公平调度和准确确认

每个数据库至多一个活动 sender。它对 enabled 且有到期工作的目标轮转调度；每目标至多一个 in-flight batch，有独立非阻塞连接池状态机。池上限不改变 batch 并发数。入队配额已满不应禁止存量投递或清理，否则无法释放容量。DNS、TLS、AUTH、connect/read/write 均须可中断且有截止时间，不能在一个目标上阻塞整个进程等待 2 秒后才服务其他目标。

每轮采用**单 sender、无落盘处理租约**模型：在短只读 `READ COMMITTED` 事务中按行数、操作数、字节数与 CPU/SQL 时间预算读取一批 `outbox_active` 中**已提交且可见**的 pending/due retry 行，完成 SQL 投影后立即释放 SQL 事务，不向 PG 写中间处理租约更新；`in_flight` 仅存于共享内存供观测与 `wait_quiescent` 判定。消息本身只经过一次入队 INSERT 和一次确认迁移；同事务另有配额桶与统计更新。

批内合并规则：仅允许合并相同 `(target, projector_version, logical_key)` 的刷新，一次操作成功只确认本批明确列出的 ticket；**禁止合并同一 key 下不同投影版本**，若同一批出现同一 key 的多个版本须按升级/序号顺序串行发送或分批执行，防止旧版本在同批内覆盖新版本。针对故障恢复期的热键风暴，可在选出代表刷新后，按有界上限（如每批最多吸收一定数量的同 `(target, projector_version, logical_key)` 到期行）一并列入本次精确确认集合，仍绝不允许按 `seq <= N` 隐式确认不可见或未选中的行。

数据库级排他 advisory lock 与 sender generation 保证单库唯一活动 sender，防止旧实例在失去所有权后提交 ack；sender 崩溃时未确认行天然留在 `outbox_active` 保持 `pending`/`retry`，不存在永久 processing 僵尸状态，重启接管后只需先建立新 Redis 会话 fence 再直接重新投影投递。投影错误应隔离至具体 identity，不能因一个 poison item 把整目标其他身份永远饿死。

### 5.3 Pipeline、原子操作与部分成功

pipeline 只减少往返次数。每条命令均须匹配具体回复，检查 Redis error 和 EXEC 内部 error；socket 写成功、QUEUED、EXEC 外层成功或发送完毕都不是 applied。

需要同一目标多键/值与 TTL 不被其他客户端穿插观察时，使用注册 Lua 或经过校验的 MULTI/EXEC 原子组；不同回执的独立原子组可以 pipeline。**原子执行不等于出错回滚**：Redis 事务内一条命令运行出错不会自动撤销其他命令，Lua 在写入后报错也不能假定回滚。投影脚本须先校验可能失败的前置条件、限制执行量，并确保部分执行后重试仍安全；无法满足时不准入。

一个回执的所有必要操作收到成功回复后，才在一个短 PG 事务中用单条原子 CTE 将精确 `seq` 列表从 `outbox_active`（校验 `state IN ('pending', 'retry')`）移入 `receipt_terminal` 并标记 `applied`。batch 内其他独立回执可先确认；单回执只完成一部分时仍未 applied，重试重新投影其完整计划。`NOSCRIPT` 只对该目标重新载入注册版本并重试，不使用任意调用者 Lua。跨两个 Redis 目标绝无原子组。

### 5.4 丢回复、不确定执行与迟到命令

Redis 已执行但回复丢失、PG ack 事务失败、worker 在 Redis 成功与 PG ack 之间崩溃，都可能造成重复执行。保留 pending/retry，记录 `execution_uncertain`；重新连接后**重新投影**最新已提交状态，而非重发旧 payload。超时不表示 Redis 没执行。

还有一个必须单独解决的竞态：旧连接超时后其服务端命令可能迟到，新连接的刷新可能先完成。仅有“每目标一个本地 batch”或关闭 socket 不能证明旧命令不会随后覆盖新值。V1 的要求是：**重连切换及 quiescent 成功前必须建立旧会话隔离，旧会话不能在新会话之后继续有效写入**。不能以唯一 seq、最大 ack 或幂等 SET 取代该隔离。

0.0.1 使用保留键 `__pg_redis_async:<安装 UUID>:<数据库 OID>:<目标名>`。由管理员在隔离的新键空间中用 20 个零和 `NX` 初始化，无 TTL。sender 在 PG 单独提交递增 epoch，把它编码为等宽十进制字符串。Redis 安装脚本要求保留键存在且持久，并且新值严格大于旧值。确认安装后，sender 才在 PG 按当前配置 generation 登记该会话获准发送。每个写入脚本在同一原子单元内检查 epoch。丢失安装回复时不能发送；新连接分配更大的 epoch，迟到安装也不能恢复旧会话。PG 控制 token 同时绑定安装 UUID 和数据库 OID。0.0.2 的池内所有连接共用同一 epoch：只有首次握手安装该 epoch，补建连接只确认 fence 当前等于 token 且 PTTL=-1，绝不重新安装。补建连接失败不能恢复旧 epoch；任一投递发生目标错误/响应不确定时整池失效，下一次投递必须提交新 epoch。确定的事件错误可以保留健康池。

暂停时，有写权限的旧会话必须被新的 Redis 屏障隔离。如果从未授予写权限，或最近一次写权限已被确认隔离，PG 持久记录可以证明静止，即使其后有未成功的握手。运行时永不重建缺失的保留键。

实现与部署必须直面三项硬约束并经原型验收（O3）：① **逐出防护**：若 Redis 使用 `allkeys-lru`/`allkeys-lfu`，无 TTL 的 fence 键仍可能被逐出并触发 fail-closed 断连循环；部署必须将目标内存策略限定为 `volatile-*` 或 `noeviction`，且保留键 `PERSIST` 并由独立 Redis ACL 保护不可被业务键前缀覆盖；② **脚本封装安全**：命名脚本必须通过扩展受控模板/入口完成 fence 前置校验，隔离用户脚本对 `KEYS`/`ARGV` 下标与 fence 键的访问，防止脚本篡改 fence 或绕过校验；③ **`CLIENT KILL` 定位**：可在支持时作为加速清理旧连接的辅助手段，但网络分区下不能替代应用级 fence 证明。

更换隔离机制时必须给出等价证明并重跑迟到请求用例。该 fence 也不替代旧 PostgreSQL 主机隔离：两个仍在主动接管的主库可以反复夺取 fence，提升前仍必须隔离旧主。

### 5.5 状态与错误分类

```mermaid
stateDiagram-v2
    [*] --> pending: 业务事务提交
    pending --> retry: 失败或执行不确定
    retry --> retry: 到期重新投影
    pending --> applied: 回复成功并原子移入终态表
    retry --> applied: 回复成功并原子移入终态表
    pending --> dead: 确定的事件错误耗尽预算
    retry --> dead: 确定的事件错误耗尽预算
    dead --> pending: 管理员显式重放同一回执
    pending --> retired: 管理员明确放弃
    retry --> retired: 管理员明确放弃
    dead --> retired: 管理员明确放弃
    applied --> purged: 保留期满批删并更新清理边界
    retired --> purged: 保留期满批删并更新清理边界
```

`purged` 是内部存储事件，不是可查询的成功状态；终态行被清理后，精确票只能得到 `unknown(reason=not_found)`，不能由序号或时间边界反推其曾经的终态。

| 类别 | 必需动作 |
| --- | --- |
| 网络断开、连接超时、DNS/TLS/AUTH/SELECT 失败、目标临时不可写、容量型 OOM | 目标级 backoff，保留未确认行；记录累计连接失败，不消耗每行 poison 预算；其他目标继续。错误是否需要人工介入独立告警 |
| 未知执行结果/worker crash | 重新获得会话所有权后重投最新状态；不因无法确定旧执行而直接 applied/dead |
| SQL 投影异常、非法计划、缺命令/模块、确定 WRONGTYPE、脚本确定业务错误 | identity 级有界重试；达到事件预算后仅该目标的该回执 dead；允许修复后重放。权限/注册错误须高优先级告警 |
| `NOSCRIPT` | 受控加载对应版本；仍失败再按具体类别处理 |
| 显式放弃工作 | `retired`，保留审计及原因；不是 applied，不能伪造同步完成 |

dead 重放只重置所选目标的原 ticket 为 pending，清除本轮 poison 次数并保留累计历史计数/脱敏审计，按原版本重算当前状态。已经 applied 的票不做“同票重放”；Redis 丢数据后重建需生成新票。重放/放弃必须有界、仅管理员执行，不能悄悄删除失败记录。

## 6. 精确回执与提交后等待

### 6.1 回执状态

`receipt_status` 返回每个精确 ticket 的状态与原因：

| 对外状态 | 含义与等待行为 |
| --- | --- |
| `applied` | 操作成功回复且已原子写入 `receipt_terminal`；唯一可计入同步成功的状态 |
| `pending` | 含未发送、暂停、连接 backoff、正在尝试或 retry；返回具体 reason/next_attempt_at；可继续等 |
| `dead` | 当前需人工修复/重放；立即返回未成功，不白等到超时 |
| `retired` | 人工放弃，终止本次等待且未成功 |
| `unknown` | 当前既不在 `outbox_active` 也不在 `receipt_terminal`；返回 `reason=not_found`。它可能来自事务回滚、错误数据库/伪造票、查询过早，或终态已超出保留窗口；这些情况在 V1 不作进一步承诺，均绝不视为成功 |

**单快照原子查票契约**：因为 ack 会将行从 `outbox_active` 原子迁移至 `receipt_terminal`，`receipt_status` 与 `wait_synced` 必须在**单条 SQL 语句的同一个 `READ COMMITTED` MVCC 快照**中联合查询两张表（如对 `unnest(receipts)` 一次 `LEFT JOIN outbox_active` 与 `LEFT JOIN receipt_terminal`）；严禁分两条语句先后查询两张表，否则迁移在两语句之间提交时会产生假的 `unknown`。

有限存储下绝不能按 `seq` 范围反推某票为 `applied`、`dead`、`retired` 或“已过期”。终态行按保留窗口清理后，单票证明已经消失，接口统一返回 `unknown(reason=not_found)`；若未来需要可证明的 `expired` 状态，必须增加逐票证明或等价的紧凑证明结构并另立版本决策。回执不是 bearer token；若票存在但调用者既非 `owner_role` 也无显式跨主体 `receipt-reader` 权限，直接报权限错误，不返回队列内部详情。跨池等待允许同一 `session_user` 或显式授予的 `receipt-reader` 角色，不依赖原 backend PID、临时表、连接局部变量或当前连接的 last sequence。

### 6.2 wait_synced 结果

`wait_synced` 返回结构化结果而非仅 boolean：

```text
wait_result = {
  outcome: applied | timeout | terminal,
  items: [{target, seq, status, reason, next_attempt_at}],
  elapsed_ms
}
```

- 参数必须为非空、无 NULL、合法 seq 的显式回执数组；重复 ticket 去重后判断，目标/回执不可省略。超过单次 ticket 上限报错，由客户端分批后自己聚合，不能截断。
- 只有所有 ticket 都 applied，outcome 才是 applied。任一 dead/retired/unknown 返回 terminal；其余项仍返回实际状态。全无终态失败但还有 pending，等到总 deadline 后返回 timeout。`timeout_ms=0` 是立即检查；不支持负值/无限等待。
- applied 结果、terminal 和 timeout 都不撤销已提交业务 SQL，也不保证失败项以后不会变化。dead 被管理员重放后可由调用者明确发起新等待。
- 等待必须在产生回执的事务 COMMIT 后进行。通过 backend 本地事务栈拒绝等待本事务尚未提交的票。使用 READ COMMITTED、每次轮询以单条联合查询取得新已提交快照；REPEATABLE READ/SERIALIZABLE 调用直接报错，不能持有过时快照误等。
- 状态通知是提示，必须轮询兜底，避免丢唤醒。等待可被 statement_timeout/取消中断，不占用目标网络连接或持有队列行锁；单次等待有总时限。
- 仅等待 A 的票不受 B pending 影响。需要两目标可见时必须同时传两组精确票；`MAX(seq)`、`last_ack`、`seq <= N` 与“源事务号小于 X”均不是替代接口。
- 应用须在支持的回执保留窗口内查询；单次等待时长小于保留窗口也不保证很旧的票仍在，超出窗口后只能得到 `unknown`。空 DML/无变更没有票时，由消费者明确走“不需要屏障”的分支，不能调用空等待取得成功。

本版把 boolean 等待细化为结构化结果并增加 `retired` 状态；`unknown` 只表示当前无法找到精确票据，不以序号或清理边界推断“已过期”。这样可在有限保留窗口内保持诚实语义；0.0.1 的 SQL 类型和签名以随包安装脚本为准。

## 7. SQL 接口

以下是已实现的调用约定，`→` 后为逻辑返回类型。类型、默认值和授权见 [SQL](../../sql)。所有会更改配置/队列的接口遵循普通 PG 事务：提交后才对其他进程生效。

```text
-- 管理员：创建显式目标；不会启用、建路由或回填
redis_async.configure_target(name text, redis_host text,
  redis_port int = 6379, redis_db int = 0,
  tls_mode text = 'verify_full', tls_server_name text = NULL,
  ca_ref text = NULL, credentials_ref text = NULL) → void
redis_async.set_enabled(target text, enabled boolean) → control_token
redis_async.rotate_target_security(target text, credentials_ref text,
  ca_ref text) → control_token
redis_async.reload_credentials() → reload_generation
redis_async.configure_limits(limits jsonb, target text = NULL) → void
redis_async.wait_quiescent(control control_token, timeout_ms int = 2000)
  → control_result  -- 提交暂停请求后调用，超时绝不等于排空

-- 迁移/管理员：版本不可变；业务调用者只能选择已授予的注册项
redis_async.register_projector(name text, version text,
  function_signature regprocedure, required_capabilities text[] = '{}',
  allowed_scripts text[] = '{}') → void
redis_async.configure_projector_policy(name text, allowed_roles regrole[],
  allowed_targets text[], key_prefixes text[]) → void
redis_async.activate_projector(name text, version text) → void
redis_async.register_script(name text, version text, source text,
  key_prefixes text[]) → script_digest

-- 受授权的入队入口/消费者触发器
redis_async.enqueue(target text, projector text, logical_key text)
  → redis_async.receipt
redis_async.enqueue_batch(target text, projector text, logical_keys text[])
  → redis_async.receipt[]
redis_async.transaction_receipts(targets text[]) → redis_async.receipt[]

-- 应用读取自己的回执；运维可有显式跨主体读取权限
redis_async.receipt_status(receipts redis_async.receipt[]) → SETOF receipt_state
redis_async.wait_synced(receipts redis_async.receipt[], timeout_ms int = 200)
  → redis_async.wait_result

-- 管理员：逐目标、可界定的操作
redis_async.replay_dead_letter(target text, max_rows int = 100) → int
redis_async.retire_receipts(receipts redis_async.receipt[], reason text) → int
redis_async.retire_target(target text, reason text) → void
redis_async.stats(target text = NULL) → TABLE（逐目标聚合）
redis_async.database_stats() → jsonb（全库预算、计数及 worker 时钟）
redis_async.set_database_delivery(enabled boolean) → control_token
redis_async.request_worker_stop() → control_token
redis_async.wait_worker_stopped(control control_token, timeout_ms int = 2000)
  → control_result
redis_async.request_worker_start() → control_token
```

控制 token 绑定本数据库、对象与 generation；等待同样必须在更改事务提交后进行并读取新快照。对已被后续请求取代的 token 返回 superseded，不能把后续 enable/轮换当成先前 pause 已完成。成功停止要求旧 sender 退出/失权、无可生效的旧网络批次，且持久化 stop 意图已生效；launcher 不能立即把它恢复为活动投递。停止/暂停的存量配额仍适用。

`retire_receipts` 必须针对已暂停并确认 quiescent 的目标，逐票校验没有 in-flight 所有权后再以原子 CTE 从 `outbox_active` 移入 `receipt_terminal` 记为 `retired`；否则拒绝。它不撤销 Redis 已经发生的副作用，不替代业务数据修复。`replay_dead_letter` 只选择 `outbox_active` 中明确 `dead` 的票，按稳定顺序最多取 max_rows；不重置同目标其他 pending/已应用票，目标暂停时重放只改为 pending 而不发送。

`retire_target` 要求消费者先停止新入队，暂停且确认 quiescent，所有未终结工作已排空或明确 retire；有并发入队/未终结行时拒绝。保留目标名称及审计墓碑，不因删除配置使等待历史票报“目标不存在”。已知目标但不存在票返回 unknown；从未注册的目标参数按配置错误拒绝。配置引用、注册项及返回值不包含凭据明文。

`configure_limits` 的 target 为 NULL 时配置本库总预算，否则配置指定目标预算；仅接受版本化白名单字段（至少 `outbox_active` 行数/字节与 `receipt_terminal` 容量），未知字段、无限/非正硬配额和破坏已有保留承诺的修改报错。缺少有效有限配额时拒绝启用发送或接受入队；已满时仍允许存量投递与清理。字段为 `active_rows`、`active_bytes`、`terminal_rows`、`terminal_bytes`。

`enqueue_batch` 在单个函数调用内校验目标、权限、投影与整体配额，按输入顺序原子插入并返回精确回执数组；用于分页回填或批量更新以降低函数调用与配额检查开销。

## 8. 消费者接入与双目标时序示例

以下 `demo` 都由消费者创建，扩展不内置其路由或触发器。示例用于说明时序；可执行的消费者位于 [consumer.sql](../../tests/consumer.sql)。前置条件是操作者已注册本库、配置有限的数据库/目标配额、部署凭据、初始化两端 fence、启用数据库投递，并创建示例角色及最小权限；省略这些部署步骤不表示扩展会暗中补齐。

### 8.1 注册投影与显式 fan-out

```sql
-- 操作者；两台不同主机，非一个 Redis 的两个客户端别名。
SELECT redis_async.configure_target(
  name => 'west', redis_host => 'redis-a.example.invalid', redis_db => 0,
  tls_mode => 'verify_full', ca_ref => 'demo-ca', credentials_ref => 'redis-a');
SELECT redis_async.configure_target(
  name => 'east', redis_host => 'redis-b.example.invalid', redis_port => 6380,
  redis_db => 4, tls_mode => 'verify_full', ca_ref => 'demo-ca',
  credentials_ref => 'redis-b');

-- 消费者对象；应用角色与后台 sender 的最小授权另由迁移授予。
CREATE SCHEMA demo;
CREATE TABLE demo.product (id bigint PRIMARY KEY, name text NOT NULL);
CREATE TABLE demo.route (projector text NOT NULL, target text NOT NULL,
  PRIMARY KEY (projector, target));
INSERT INTO demo.route VALUES ('product', 'west'), ('product', 'east');

CREATE FUNCTION demo.project_product_v1(logical_key text, context jsonb)
RETURNS jsonb LANGUAGE sql STABLE
SET search_path = pg_catalog
AS $$
  SELECT jsonb_build_object('operations', jsonb_build_array(
    COALESCE(
      (SELECT jsonb_build_object('kind', 'set',
                'key', 'demo:product:' || p.id::text,
                'value', jsonb_build_object('name', p.name)::text,
                'expiry', jsonb_build_object('kind', 'none'))
       FROM demo.product AS p WHERE p.id = logical_key::bigint),
      jsonb_build_object('kind', 'delete',
        'keys', jsonb_build_array('demo:product:' || logical_key))
    )
  ));
$$;

SELECT redis_async.register_projector('product', 'v1',
  'demo.project_product_v1(text,jsonb)'::regprocedure);
SELECT redis_async.configure_projector_policy('product',
  ARRAY['demo_app']::regrole[], ARRAY['west','east'], ARRAY['demo:product:']);
SELECT redis_async.activate_projector('product', 'v1');
SELECT redis_async.set_enabled('west', true);
SELECT redis_async.set_enabled('east', true);
```

常见消费者会安装 AFTER trigger，读取 `demo.route` 并为 OLD/NEW 所需 identity 各入队（批量回填或语句级展开时可用 `enqueue_batch`）；重命名/删除要覆盖旧键。这里为说明调用顺序，显式入队。实际应用应由触发器封装 fan-out，避免 API、直接 SQL 或维护脚本漏掉其中一份；禁止 trigger 向 Redis 直接发命令。

```sql
-- 池连接 C1；BEGIN/COMMIT 之间只有数据库操作。
BEGIN;
UPDATE demo.product SET name = 'tea' WHERE id = 42;
SELECT redis_async.enqueue('west', 'product', '42'); -- 示例 ticket (west, 100)
SELECT redis_async.enqueue('east', 'product', '42'); -- 示例 ticket (east, 101)
SELECT redis_async.transaction_receipts(ARRAY['west','east']);
-- 应用复制返回的精确数组；必须在最后一次相关 DML 之后收集。
COMMIT;

-- COMMIT 成功后可将 C1 还池；C2 连接同一数据库、具备同一票据读取权限。
SELECT redis_async.wait_synced(
  ARRAY[ROW('west',100)::redis_async.receipt], 200);
SELECT redis_async.wait_synced(
  ARRAY[ROW('west',100)::redis_async.receipt,
        ROW('east',101)::redis_async.receipt], 200);
-- ticket 数字只是示例；应用必须传实际返回值，不能计算/猜测。
```

假设产品 42 已存在且 UPDATE 成功；若零行更新，消费者不应凭空解释出“业务变化已同步”。路由快照、未绑定投影怎么处理、订阅后回填、移除路由时隔离旧写事务等都是消费者自己的事务/上线规则。注册项 allowed_targets 是授权边界，不是自动 fan-out 的业务路由。

### 8.2 一个目标不可用时

| 时间 | PostgreSQL/应用 | west | east |
| --- | --- | --- | --- |
| t0 | 配置两目标；east 网络不可达 | enabled | enabled，但连接失败 |
| t1 | C1 修改并入队 `(west,100)`、`(east,101)`，尚未提交 | 不得收到本事务写入 | 不得收到本事务写入 |
| t2 | C1 COMMIT，logged 行可见；唤醒只是提示 | sender 新快照计算当前 product | 独立 backoff |
| t3 | west 回复成功，PG 提交该票 applied | 值更新 | east 票仍 pending/retry |
| t4 | C2 等 west 票 → applied；等两票 → timeout 并列明 east pending | 不需为 east 再发一遍 | 积压仍在 |
| t5 | 不产生任何新业务写入；修复 east 网络 | 不受影响 | 周期 sweep 自主重连，重新投影 |
| t6 | east 回复成功且 PG ack 提交；再等两票 → applied | 历史 west 票仍有效，直到清理 | 当前值与最新已提交源一致 |

如果 t4 与 t5 之间产品再次更名，east 重试投影新名称；receipt 是刷新义务，**不是保存历史值的事件**。west 的旧 applied 票也不声称它已经看到了后一次修改；后一次修改有自己的新票。

### 8.3 序号分配不是提交顺序

事务 T1 先为对象 A 分配 `(west,110)` 后保持未提交；T2 为同一对象 A 入队 `(west,111)` 并先提交（例如先入队再进行受控源表更新，避免测试被同一行锁顺序掩盖）。worker 可应用 111，而 110 尚不可见。此时不得确认 110。T1 随后完成源修改并提交，worker 必须发现 110 并按此时最新已提交源刷新；若 T1 回滚，110 永远只是空洞。扫描只看 `seq > last_ack` 会遗漏该提交，故明令禁止。

## 9. 后台进程生命周期与运维

### 9.1 启动、调度、停止

1. 通过 `shared_preload_libraries` 加载扩展，保留其他扩展配置；安装 SQL 扩展不自动注册任何数据库或目标。
2. cluster launcher 通过 `pgrx 0.20.1` 的 `BackgroundWorkerBuilder` 以 `BgWorkerStartTime::RecoveryFinished` 向 postmaster 注册，recovery finished 后才允许投递。standby/recovery 期间不得向 Redis 写入。
3. launcher 从管理员维护的持久数据库 allowlist 配置读取待管理数据库名称及 sender 角色，而不是仅靠易失共享内存或遍历所有应用库/模板库查目标表。启动、reload、周期 sweep 和提升后重读；数据库不存在、禁止连接或未安装扩展时给出可观测错误并 backoff。
4. 每次连接具体数据库后验证非模板、扩展版本、`database_control` 和角色，再以数据库级互斥取得唯一 sender 所有权。dynamic background worker 使用 PostgreSQL 本地连接机制；不新建应用服务或经 TCP 连回 PG 做队列消费。
5. `max_workers` 限制数据库 sender 总数，launcher 额外占一个 PostgreSQL worker slot。目标数不直接变成进程数；注册数据库超出 slot 时需轮转时间片、公平重新调度并保证不会让积压库永久饿死。slot 满有告警，不静默漏库。
6. 正常运行周期扫描 enabled 目标、到期 retry、控制请求和终态清理；启动时先完成目标网络会话接管（安装新 fence）再扫描 `outbox_active`，无需复杂的落盘处理租约恢复状态机。没有业务写入也应启动与恢复。
7. SIGTERM/postmaster death/数据库 drop/角色连接失败时响应中断；未确认工作保留。优雅退出有 deadline，强制退出后的不确定发送按 §5.4 处理；不能依赖进程退出回调完成唯一持久性工作。受 **`pgrx 0.20.1` 错误展开约束**：`notice!()`/`warning!()` 等低于 `ERROR` 的日志回调现可触发 panic unwind，所有 Rust `Drop` 路径严禁调用 Postgres 日志/报告函数，防止二次 panic 导致 backend abort。
8. `set_database_delivery(false)` 暂停全库发送但允许 worker 保持管理/观测；`request_worker_stop` 提交持久 `stopped` 意图并唤醒/停止 worker。冷启动或 PG 重启后，launcher 若在共享内存中尚无该库停止态缓存，仅拉起一次轻量检查连接：worker 读到 `database_control = stopped` 后在共享内存登记该停止态并立即退出（不建 Redis 连接、不投递、不再周期重拉），直到管理员调用 `request_worker_start` 提交新状态并经共享内存通知 launcher 才恢复；具体控制面细节见 O2。
9. DROP/测试销毁前先隔离目标、提交 stop 并确认 stopped，再从 allowlist 移除并 reload（阻断 launcher 再次派生任何检查或投递连接），最后 `DROP DATABASE`；不能在后台连接仍会重建时反复尝试 DROP DATABASE。

数据库重命名/OID 变化需要运维更新 allowlist 并重新核实身份。template/克隆默认无 allowlist 注册，worker 还必须拒绝模板数据库；复制了配置表不等于获准向原目标发送。数据库恢复到旧备份可能复用 ticket 空间；外部历史回执不能直接用于恢复后的库，恢复流程必须作废旧客户端票并重建目标。

受支持的卸载流程必须先停止新入队、处理/明确放弃未终结工作、排空隔离网络、停止 worker 并移出发现，再删除扩展；不能通过 DROP CASCADE 充当正常清理。升级同样先核对活跃 worker、所引用投影版本和表格式兼容性；迁移不能丢失精确票或把未确认行改成 applied。V1 不承诺在线升级，升级/卸载前置检查和拒绝路径属于实现验收。

### 9.2 主从提升与恢复

提升前的操作顺序是：**隔离旧 PostgreSQL 主库到 Redis 的写路径/旧进程，确认隔离有效，再允许新主向同一键空间投递**。扩展不提供跨主机 STONITH、外部共识或自动双主仲裁。不能因新主 `pg_is_in_recovery()=false` 就认定旧主已失去 Redis 写权限。

新主启动后从实际 pending/retry 行恢复，不能从最大 seq/ack 之后恢复。物理副本或备份可能缺失曾经已向 Redis 写过的 SQL/回执，Redis 也可能比数据库恢复点更新；消费方需停止使用相关缓存、隔离旧写入并针对服务目标重新协调源数据/缓存、清理孤儿后再恢复读。已 applied 不会自动重放，也无法发现 Redis-only 键。

### 9.3 可观测性

`stats(target).limits.pool` 暴露配置的 min/max（非实时连接计数），`database_stats().retention` 暴露生效的 applied/retired 时长。`stats` 至少提供每目标与数据库维度的 pending/retry/dead/applied/retired 数、最老待办年龄（含暂停/backoff）、最近成功 ack 时间、下一次重试、连续连接失败、事件错误计数、积压字节预算、共享内存 `in_flight` 数、配置/连接 generation、`oldest_retained_terminal_at`、pause/stop 期望与完成状态、worker PID/启动时间/发现延迟、最近一轮调度时间。计数可分精确与估计，但必须标明，不能像 `pgmq.metrics()` 那样在每次监控抓取时无界全表扫描大表。监控角色（如 `pg_monitor`）仅可获授脱敏聚合入口 `stats`，严禁直接授予 `outbox_active` 或 `logical_key` 列的 `SELECT` 权限。

日志用稳定错误类别、目标名、受限 ticket/控制 generation；不记录密码、DSN、logical key、Redis 值、命令参数或可能含秘密的原始 SQL 异常。原始队列/dead 详情仅管理员可查且仍须脱敏。指标 label 只用受上限控制的目标/类别，避免键、ticket、事务号形成无界 label。最大 seq 可用于诊断，禁止命名为“已同步水位”。

告警至少覆盖 worker 未运行/slots 不足、长时间未调度、目标连接失败、最老 pending 超预算、dead 新增、配额临界、清理滞后和凭据 reload 失败。测量入队/提交额外耗时、逐目标 commit-to-ack p50/p95/p99、丢回复次数、故障恢复吞吐；本版不预先承诺延迟 SLO。

## 10. 安全、容量与清理

### 10.0.1 角色与权限

- 撤销 PUBLIC 对入队、配置、注册、重放/退休、原始表和控制函数的直接权限。建议分离 operator、migration/projector-owner、sender、应用 receipt-reader 角色；最终角色名由安装者选择。
- 应用只获具体 projector/target 的入队能力或通过狭窄消费者 trigger 入口写入，不能提交 host、SQL、Lua、Redis 任意命令。sender 仅获源投影所需读权限及扩展内部状态权限，不要求成为业务表所有者。
- SECURITY DEFINER 入口必须固定可信 search_path、限定对象名并验证调用身份/参数；默认记录 `session_user` 作为 `owner_role` 用于跨池回执授权，不能把 definer 角色当所有票的业务所有者。采用共享数据库登录角色 + `SET ROLE` 的多租户场景下，租户隔离仍须由消费者入口负责。
- 注册接口校验函数签名/所有权、版本、可用角色、目标授权、键前缀和操作预算；脚本 source 仅迁移管理员可提供。注册项不构成代码沙箱，受信任迁移作者可写恶意函数，需正常代码评审。
- endpoint 配置是网络出口能力，仅管理员可改；Redis ACL 限制到该目标允许的业务前缀及扩展保留元数据前缀，禁止 FLUSHDB/FLUSHALL、任意 CONFIG 和脚本逃逸。凭据只对 sender 可读。

### 10.2 有界资源与背压

必须限制：数据库/目标数量、连接数、每批行/操作/字节、logical key 长度、投影输出/脚本大小、SQL 与网络耗时、等待票数/等待者、队列与终态行占用、清理量。身份与值过大必须报错，不能截断后确认。

“无限保留所有 pending”与“无限故障期间仍无条件接受新写入”不能同时满足有限磁盘。本版选择：**不按年龄静默丢弃 pending/dead；到达硬配额时拒绝新的 enqueue，使所在业务事务失败**。软阈值提前告警；每目标配额防止故障目标独占共享容量，数据库总配额仍可能使其他目标事务失败。需要双目标的一笔业务变更若任一目标已满，整个事务不能只保留健康目标副本。

配额检查/计数必须与入队和 savepoint rollback 同事务、并发安全，不能用有竞态的 `count(*) < limit`，**也禁止用每目标单行计数器表 `UPDATE` 把所有并发业务事务串行排锁至 COMMIT**；0.0.1 对每个作用域使用 16 个 logged 配额桶，以 SKIP LOCKED 预留，回滚自动释放。逻辑配额不是文件系统硬上限：WAL、索引、bloat、autovacuum、临时文件和备份另留空间。死信进入自身配额仍不能自动删除；逼近限额时告警，修复重放或显式 retire 后才释放。命中硬限额时不回退到同步网络写或内存丢弃。

### 10.3 终态清理与保留窗口

`applied` 与 `retired` 仅以窄行形式保存在 `receipt_terminal`（不含 `logical_key` 与 payload），分别自 `terminal_at` 起保留支持窗口（默认 24 h）与审计窗口（默认 7 d）。0.0.2 管理接口 `set_retention(applied interval,retired interval)` 按数据库配置两种窗口，仅管理员可调用；要求正且有限、不含日历年/月，天规范为固定 24 h。配置以单独的可 dump 表保存，默认无行时取默认值；逻辑恢复带回显式保留策略，但不恢复 sender 运行意图/旧安装身份。清理只处理 `receipt_terminal` 中到期终态，按有界 batch 删除（或按时间范围分区整区淘汰）并更新该目标的 `oldest_retained_terminal_at` 等时间型观测元数据。`outbox_active` 中的 `dead`/`pending`/`retry` 绝不因旧或 paused 被清理。`retired` 仍不等于成功；清理后不会生成可用于单票判定的序号水位。

保留窗口内终态配额不足时背压新入队，而不是提前删除已承诺可等待的票；由于取消了逐行 `receipt_expiry` 墓碑表，清理终态本身直接释放空间，不会出现“清理需要写墓碑却因墓碑满而卡死”的死锁。缩短窗口明确作用于已存在的 terminal_at，使其可在下一轮清理过期；调用者须据此调整等待方的预期。延长窗口不能找回已删除证明。配置提交前的已启动清理可按其旧快照完成；暂停/停止 sender 可使清理滞后，保留期不是精确删除时刻。autovacuum/索引维护及清理成本计入预算。

## 11. 0.0.2 默认值与可调整预算

| 参数/预算 | 初始建议 | 说明 |
| --- | --- | --- |
| 数据库 sender 上限 | 4 | launcher 另占 1 slot，并与其他 PG 后台扩展预留容量 |
| 每库目标上限 | 16 | 每目标独立池；提高需容量评估 |
| 每目标池 min/max | 1/1，可配 min≥0、1≤max≤32、min≤max | min 为最小空闲目标；每目标仍最多一个 in-flight batch；不承诺池饱满或吞吐提升 |
| 每目标 batch | 128 行、512 操作、1 MiB 编码请求，先到者为准 | 单回执不能超计划上限；不能拆坏原子组 |
| 热键批内吸收上限 | 128 行/批 | 仅合并同 `(target, projector_version, logical_key)` 到期行并逐票精确确认 |
| 无通知 sweep | launcher 500 ms，空闲 sender 250 ms | 包括启动恢复；不是延迟 SLO |
| connect/command 总 deadline | 分别 2 s | 通过非阻塞调度隔离，不能阻塞全库 |
| 投影 SQL deadline | 每次 100 ms | 使用 statement timeout/受控事务，不跨网络持锁 |
| backoff | 100 ms–30 s，带 jitter | 目标连接失败与事件错误分开计数 |
| 确定事件错误预算 | 10 次 | 非网络失败次数；需验证 poison 不饿死其他身份 |
| wait 默认/上限 | 200 ms / 30 s | 每调用最多 1024 个不同 ticket；不承诺 200 ms 必定完成 |
| applied/retired 保留默认 | 24 h / 7 d，管理员可配置 | 仅存窄行 `receipt_terminal`，从 `terminal_at` 起算；清理后只更新时间型观测元数据，不用于单票判定 |
| 清理/重放 batch | 每种终态每轮 100 行 / 重放默认 100、最多 1000 行 | 管理操作也须有总行数/时间上限 |
| logical key / 单票投影输出 | 1 KiB / 256 KiB | 具体字节编码与协议上限要固定 |
| 每目标/每库 outstanding 软、硬配额 | active 65,536 / 262,144 行；terminal 各为对应 active 的 4 倍；字节预算见 README | 分别约束 `outbox_active` 与 `receipt_terminal` 的行数/估算字节 |

上述数值是起始测量点；容量硬值、吞吐和公平性延迟预算必须在真实故障与负载下确定。不能把此表写成已完成的性能结论。

## 12. 实现决策与发布前验证

| 编号 | 当前已选方案 | 尚待验证或决定 |
| --- | --- | --- |
| O1 工具链 | PG15–19、pgrx 0.20.1、Rust 1.99.1；每个 major / amd64、arm64 单独构建、打包并验收；Redis 客户端 1.8.0 + rustls | 具体提交的十组矩阵结果以 CI 为准；0.0.1→0.0.2 离线升级、其他 Redis 版本和生产性能须逐提交验证 |
| O2 生命周期 | 持久 SIGHUP allowlist、每库排他锁、超额时 5 秒轮换；持久停止意图 + 共享内存提示 | 部署预留 worker slots，实测大量库同时恢复时的延迟 |
| O3 迟到写入 | 先提交递增 epoch，再在 Redis 安装，再按 generation 授予写权限；缺键拒写；不依赖 CLIENT KILL | 部署验证保留键 ACL、逐出策略和主机 fencing；断电回档需重建 |
| O4 存储 | 活跃表、窄终态表、16 个配额桶；入队同时预留终态容量；锁竞争可能保守拒绝。清理后不推断历史 | 测 WAL、autovacuum、bloat 和长期离线后恢复吞吐，再决定是否时间分区 |
| O5 身份与密钥 | 预建 NOLOGIN sender；session_user 归属，受限 invoker 投影；0600 文件和按目标轮换 | 部署演练 CA 替换、权限错误和提升节点材料配发 |
| O6 ABI | 显式 composite 票/等待结果、generation 控制 token；受限脚本模板与版本化投影 | 0.0.2 提供 0.0.1 离线升级 SQL，保留终态回执与配置并补充默认池；未来不兼容接口须新版本及迁移 |
| O7 容量与延迟 | 有限行/估算字节、deadline 与 poison 预算；applied 到 Redis 回复 | 业务负载下的容量阈值和延迟 SLO；不保证 AOF/副本持久化 |
| O8 队列依赖 | 不要求安装 pgmq 或其他扩展 | 只有满足 §2.1 全部条件才重做队列选型 |

消费者如何路由、鉴权、唯一业务写入者和上线切读不是这些扩展的隐含实现内容，继续由消费者决定。两阶段事务 V1 明确不支持，未来扩展需另立设计。

## 13. 真实服务验收矩阵（判据；执行情况另记）

### 13.1 环境和判据

使用**真实、一次性 PostgreSQL 15–19（每个 major / 架构加载对应 `pgrx 0.20.1` 构建产物）和两台不同主机的独立 Redis A/B**，主机名、IP/服务身份、认证、DB 可区分。可使用隔离的测试节点/网络命名空间部署，但不能用同 Redis 上两个 DB 替代双主机基础场景；同主机多 DB 另作补充。固定并记录 PG、扩展、Rust/`pgrx` 和 Redis 版本/构建摘要，TLS/ACL、内存逐出策略、持久化设置及全部预算。所有服务、故障注入网络和键空间均为测试独占，禁止指向生产。

观测必须同时包含 SQL 源状态、outbox/精确回执和**直接读取两端 Redis 的值/删除/TTL**；仅看统计计数不合格。丢回复/迟到请求通过可控网络代理/网络故障层注入，Redis 仍为真实服务。用确定的同步点控制事务、Redis 执行与 PG ack，避免只靠 sleep/概率制造竞态。每项记录输入、故障点、具体票、时间线和判据。标注“不发生”时需观察到设定的调度/超时窗口，而非瞬间检查。

### 13.2 功能与故障

| ID | 操作/故障注入 | 必须观察的结果 |
| --- | --- | --- |
| A01 | 新安装、无 allowlist/目标/消费者注册；克隆模板库 | 扩展 inert，无 Redis 外发；模板 worker 拒绝启动。显式注册测试库后才有发送 |
| A02 | A/B 两主机、不同凭据与 DB；仅向 A 入队，再双目标入队 | 只有明确目标更新，正确 SELECT；未订阅命名空间不变；补测同主机不同 DB 无串库 |
| A03 | 未知名字、目标身份修改、TLS 名称/CA 错误、坏 AUTH、坏 DB | 未知/非法配置明确失败；握手故障目标不发送且不回退，另一个目标继续；无 localhost/default/匿名连接 |
| A04 | DML+双目标入队后保持事务打开，再 ROLLBACK；提交另一个事务 | 打开与回滚事务均无发送；只有真正提交的行可见；回滚 ticket 为 unknown，序号空洞不妨碍恢复 |
| A05 | 顶层入队，SAVEPOINT 后再入队并 ROLLBACK TO；另测 RELEASE 后顶层回滚 | 仅最终存活行收集/发送；已撤销子事务票不能误报 applied；无子提交泄漏 |
| A06 | T1 先分配小序号延迟提交，T2 大序号先提交，再提交/回滚 T1；另测同 key 存在 v1/v2 两版本及热键大积压 | 先应用 T2 不使 T1 获确认；T1 真提交后被发现且重新投影；不使用水位跳过。同 key 不同版本不合并且旧版不覆盖新版；热键批内吸收逐票确认 |
| A07 | 阻断 B 连接，同时向 A/B 持续提交 | A 在预先设定的健康预算内继续；B 独立 backoff，不耗每行 poison 次数。A-only wait 成功；双目标 wait timeout 列明 B pending |
| A08 | A07 后停止所有业务写入，恢复 B 网络 | 周期 sweep 自主发现并恢复 B；无需新事务/NOTIFY；最终 B 与源当前状态一致，A 不被无故重放 |
| A09 | 阻断 B 的 DNS、TLS 握手或读回应，使它耗满 deadline | A 的调度不等待 B 的阻塞调用；证明 DNS/TLS 同样有界。其他 DB 超 slots 时轮转继续 |
| A10 | 投影后、Redis 发送前修改/删除源；失败后再重试；含过期/撤销对象 | 下一次尝试重新投影，最终旧正值消失；不把源事务/上次 payload 当权威。新提交有自己的票 |
| A11 | Redis 已执行后丢回复；同时再提交新状态，重试并直读值/TTL | 未拿回复的票不提前 applied；重复替换/删除和脚本幂等，最新状态收敛；不出现重试计数器副作用 |
| A12 | 旧连接请求延迟至新连接更新后；另丢 fence 安装回复 | 旧会话写被 fence 拒绝，不能覆盖新状态；不明安装不发送业务写，迟到 token 不使旧业务会话复活；否则 O3 未通过 |
| A13 | pipeline 内一票多操作部分失败，另一票成功；EXEC/Lua 内运行错误 | 仅完整成功票 applied；不把外层回复当全部成功；部分执行可重试修复。原子组不被其他客户端穿插，但不假定运行错误会回滚 |
| A14 | 清 SCRIPT cache、禁用模块/命令、制造 WRONGTYPE/投影异常 | NOSCRIPT 受控重载；确定错误按身份到 dead，无错误 ack；健康身份/目标继续；修复并只重放指定目标票 |
| A15 | 收集票后 COMMIT，将连接还池，用同数据库另一池连接等待 | 精确 A/B 票可查；无连接局部依赖。空数组/非法票参数报错；同事务等待、RR/Serializable 明确拒绝 |
| A16 | 覆盖 pending、dead、retired、`unknown(reason=not_found)`（包括终态已被清理的票）；wait 超时/取消及丢唤醒 | 只有全 applied 成功；terminal 与 timeout 可区分；单快照联合查表可见后续 ack；取消不撤销业务，unknown 不伪装成功 |
| A17 | 暂停 B 提交后立即检查，再等具体 generation quiescent；继续向 A/B 入队 | 暂停后不取新 B batch；返回 quiescent 前允许已有 in-flight，之后旧 B 会话无有效写；A 继续，B 行保留，resume 无新业务写即可恢复 |
| A18 | 仅轮换 B 凭据/CA，注入旧引用失效、reload 失败 | 仅 B 重连，A 不断；失败不降级认证/TLS、不改 endpoint；未知 batch 重新投影；日志无秘密 |
| A19 | B 存在 pending/dead/applied 时尝试改 host；改用新名 C 并消费者回填 | 原地重定向被拒；旧票仍属 B，C 新票与旧票分离。退休要显式处理存量；名称不复用 |
| A20 | kill sender：投影后、socket 写后、回复后、PG ack 提交前/后；restart PostgreSQL；触发错误路径析构 | 未确认行留在 `outbox_active` 无需恢复处理租约即可重试；已 applied 不伪回退；无新业务写也恢复；唯一 sender/旧会话隔离成立，且无 `Drop` 二次 panic abort |
| A21 | launcher 重启/slots 满、数据库 stop 后全 PG 重启、数据库掉线 | allowlist 自主发现但尊重持久 stopped；不重复活动 sender；显式 start 后恢复，无永久 processing；发现失败可观测 |
| A22 | PG recovery/standby 启动；先隔离旧主再提升；对照不隔离旧主的禁止场景 | recovery 无 Redis 写；提升后仅新主发；运行手册要求隔离证据，不能宣称扩展自动防双主。异步复制缺失事务后触发重建流程 |
| A23 | Redis 重启/清空、PG 恢复旧备份，各有 applied 历史票 | 历史 applied 不冒充当前完整缓存；用新票回填并处理孤儿。旧备份客户端票作废；无全库 FLUSHDB |
| A24 | 多并发入队（含 `enqueue_batch`）达到目标/DB 硬配额，含 savepoint rollback；B 长期离线 | 配额并发安全且无单行锁串行瓶颈；超限 DML 整体失败，双目标无半提交；不静默丢 pending/dead；健康目标共享容量风险可观测 |
| A25 | 人工推进清理期限，构造长等待、dead 和未到期票，持续触发 `receipt_terminal` 清理 | 保留窗口兑现；只清到期终态，dead/pending/retry 不清；清理后仅更新时间型观测边界，旧票统一返回 `unknown(reason=not_found)`；清理有界且无额外墓碑表膨胀 |
| A26 | 普通角色尝试任意 enqueue/目标/脚本、原表 DML、跨主体票查询；`pg_monitor` 查 `stats` 与原表；RLS 与 definer 搜索路径攻击 | 最小授权生效；监控角色仅可查 `stats` 不可见 `logical_key`；无秘密泄漏；`SECURITY DEFINER` 触发器以 `session_user` 归属并允许跨池等待 |
| A27 | 消费者自管触发器/投影函数与 logical-key 生命周期，订阅或版本变更期间并发回填，计划超限 | 扩展不猜业务规则；消费者为每个显式目标和需要失效的 key 产生精确票；超限明确失败不截断；回填完成与已应用是两个判据 |
| A28 | 入队后尝试 PREPARE TRANSACTION；再回滚并恢复正常 DML | V1 明确拒绝，不出现未提交发送或无法回收控制状态；后续事务可正常工作 |
| A29 | 卸载/升级前检查存量与投影版本；销毁测试库并重新启动 launcher | 未终结工作/活跃连接时禁止危险卸载；停、隔离、移除发现后可安全 drop，不自动重连旧测试目标 |
| A30 | 高并发 ack 迁移 `outbox_active -> receipt_terminal` 时持续执行 `receipt_status`/`wait_synced`；另测 `pg_dump` 逻辑恢复到新库 | 单快照查票全程零假 `unknown`；逻辑恢复的新库默认 inert、不自动向旧目标发送，也不带入旧库有效回执 |
| A31 | min/max 配置、相同值、NULL/负值/越界、savepoint rollback、仅 B 缩容、杀死连接；用 CLIENT LIST 观察实际连接 ID | min/max 生效且有界、健康连接复用、B 旧连接关闭而 A epoch 不变；min=0 可按需连接；修复不突破上限；多连接下丢回复/迟到写入仍 fencing |
| A32 | 设置/回滚保留窗口，终态跨过独立窗口，缩短/延长、逻辑 dump/restore | applied/retired 独立过期，清理后 unknown，不删 pending/retry/dead；预算准确；配置恢复但 sender 惰性；无限/日历月及非正值拒绝 |
| A33 | 私有安装先启动 0.0.1，明确退休积压并保留回执/配额，停止后换 0.0.2 库并执行 SQL 升级 | 版本匹配、目标/终态回执/授权/配额保留；旧目标默认池 1/1；新管理 API 非 PUBLIC；不自动恢复投递 |

### 13.3 性能、容量与交付证据

分别测无扩展基线、单目标、双健康目标、B 故障、B 恢复、大死信队列和清理并发。报告业务提交开销、A/B 各自 p50/p95/p99 ack、目标/数据库公平调度最大延迟、积压增长、WAL/索引/bloat、内存/连接上限及恢复吞吐；逐项对应 §11 的预算调整。没有实测前不写“满足性能目标”。

SQL 内可验证的注册、事务/savepoint、权限、配额、回执和控制 token 契约由 pgTAP 执行；由 Perl 标准 TAP runner 判定结果。网络与多进程故障、并发提交、崩溃恢复和物理提升继续使用真实服务夹具，不能用 SQL 状态注入替代。CI 对 PostgreSQL 15–19 × amd64/arm64 的十个组合分别运行这两部分。

测试报告应列出每条 ID 的通过/失败/未执行、环境摘要、故障注入方法、日志/SQL/两端读值证据和未关闭问题。O1–O8 的验证及必要矩阵通过是发布条件。可重复执行的测试入口和当前实现参数见 [README](../../README.md)，实测记录见[验收记录](../verification.md)。

## 14. 参考资料

- [pgrx v0.20.1 Release Notes](https://github.com/pgcentralfoundation/pgrx/releases/tag/v0.20.1) 与 [pgrx v0.20.0 Migration Guide](https://github.com/pgcentralfoundation/pgrx/blob/v0.20.1/v0.20.0-MIGRATION.md)：Rust 1.99.1+、PostgreSQL 15–19 feature、target bundle 跨平台打包及错误展开安全要求。
- [pgmq v1.13.1 SQL 源码](https://github.com/pgmq/pgmq/blob/v1.13.1/pgmq-extension/sql/pgmq.sql)：上游版本的队列、归档、通知与权限实现，用于 §2.1 选型评估。
- [PostgreSQL 18 Background Worker Processes](https://www.postgresql.org/docs/18/bgworker.html)：原生 launcher/dynamic worker 生命周期与 recovery start 条件；0.0.1 使用这些原生机制及其 pgrx 绑定。
- [Redis pipelining](https://redis.io/docs/latest/develop/using-commands/pipelining/)：pipeline 是批量往返优化。
- [Redis transactions](https://redis.io/docs/latest/manual/transactions/) 与 [Lua scripting](https://redis.io/docs/latest/develop/interact/programmability/eval-intro/)：隔离执行、回复及错误语义；不能据“原子”推导出运行错误回滚或跨 PG/Redis 原子提交。

连接池依赖参考：[bb8 0.9.1](https://docs.rs/bb8/0.9.1/bb8/)、[redis-rs 1.8.0](https://docs.rs/redis/1.8.0/redis/)。
