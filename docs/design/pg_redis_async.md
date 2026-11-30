# pg_redis_async 设计契约

`pg_redis_async` 处于 **early beta，不适合生产使用**。本文以 **0.0.2**（SQL schema ABI **2**）为基线。已发布接口示例见[中文 README](../../README.zh-CN.md) 和 [English README](../../README.md)。[第 5.2 节](#database-destinations)是尚未发布的数据库级目标管理提案。[设计评审](../design-review-spec.md) 说明 `F-01`–`F-45` 的修订依据。[验收要求](../acceptance.md) 定义正确性用例和各工作负载下的性能预算。

## 1. 责任边界与拓扑

PostgreSQL 是源状态权威；扩展负责同事务 logged 工作、原生 worker、独立 Redis 池、投影执行、计划校验、投递/回执、重试/死信、fencing、容量和控制。消费者负责业务表、触发器、路由、依赖展开、缓存键/TTL、回填、读侧策略、其他 writer 协调和发布门禁。没有业务规则内置、广播、应用 worker 或附加队列插件依赖。

支持标准 PostgreSQL 15–19，各 major/架构独立构建；minor 基线与工具链以 README/Cargo 为准。Redis 范围随客户端，实际命令、模块、ACL 必须自行验证；不实现 Cluster/Sentinel 自动发现或任何隐式目标回退。

```mermaid
flowchart LR
  B[当前业务库中的源表] -->|同一 DML 事务| Q[redis_async.outbox_active / dirty_set]
  Q --> P[本库 sender 主线程：SPI / READ ONLY 投影]
  P --> C[有界 work channel]
  C --> I[独立 Tokio I/O 线程]
  I --> A[Redis A 独立池]
  I --> R[Redis B 独立池]
  I -->|结果 channel + self-pipe| P
  P --> T[本库 redis_async.receipt_terminal]
```

扩展安装在已有业务数据库，固定 schema `redis_async`。outbox 与源表同库，事务可跨 schema 原子提交；没有另建投递数据库的要求，也不跨 PG 数据库代投事务。launcher 在不连接任何业务库、`template1` 或维护库的前提下扫描共享目录 `pg_database` 以匹配 allowlist，避免阻塞 `CREATE DATABASE`。

## 2. 已定事务与回执语义

- `enqueue` / `enqueue_batch` 与 DML 同事务，logged 行和本地票收集均遵从顶层与 savepoint 回滚。提交回调只发本地唤醒提示，不做 DNS/TLS/Redis 网络。
- `(target,seq)` 为精确票。序号可以先分配后提交、乱序提交或留下空洞，任何最大值、水位或区间都不能证明单票成功。
- `transaction_receipts(targets)` 在原 DML 事务最后收集最终存活票。提交后可以换同库、同授权主体的池连接等待；不依赖原 backend。
- `receipt_status` 在调用方隔离级别下，用同一快照联合查询 active/terminal，并执行 owner 与读权限检查。`wait_synced` 要求 READ COMMITTED，每次重查取得新快照。当前逐次动态规划，以便已经挂起的 wait 能读到新 ATTACH 分区中的终态。复用计划时须覆盖空分区树、已提交或回滚的分区 DDL 及等待期间换日（F-40）。全部 applied 才返回 applied，任一 dead/retired/unknown 返回 terminal，其余情况到时返回 timeout。
- applied 是历史确认：收到成功 fenced Redis 回复并提交 PG ACK，或明确返回本地 noop；不代表 Redis 当前内容/AOF/副本持久化。retired 是显式放弃，不是成功。证明已清理、未授权或未找到默认统一 unknown。
- 至少一次：写入后丢回复、PG ACK 中止、sender 崩溃都允许重投；每次重新计算最新已提交状态，不回放旧 payload。无 exactly-once、跨目标同时可见或全局提交顺序保证。
- 所有扩展修改禁止带入 PREPARE TRANSACTION。每事务内部修改/票收集硬上限 65,536；batch/等待最多 1,024 项。

## 3. 两种工作模式

| 模式 | API | 持久状态 | 使用场景 |
| --- | --- | --- | --- |
| 精确回执 | enqueue / enqueue_batch | outbox_active + terminal receipt | 调用者需要精确提交后屏障 |
| 合并脏键 | mark_dirty / mark_dirty_batch → void | dirty_set，一键一行 | 高频 trigger 驱动的 dirty-cache 收敛 |

`dirty_set` 主键 `(target,projector,logical_key)`。upsert 按规范键顺序锁行并增加 `dirty_gen`，刷新版本/策略、恢复 pending。完成只删除 `dirty_gen=taken_gen` 的行；网络期间的新提交不会被旧 ACK 清除。该模式没有逐次回执或 terminal 记录，但仍受不同键数量/字节配额和 dead 状态约束。热点同键有必要的行级写竞争，不承诺完全无锁。

两种模式可并存。batch 按身份、revision、policy 分组，不跨不同版本合并。较旧 pending/retry revision 保持顺序，较旧 dead 不阻塞新版。重放只针对当前激活 revision，过期版本 dead 需要显式退休，防止旧投影覆盖新 schema 的值。

## 4. 持久对象、索引与 dump

所有状态表均 LOGGED；共享内存不代替持久工作。终态分区计数与实际行变更同事务；普通工作准入不读取或锁定该计数表。

| 表/视图 | 内容 |
| --- | --- |
| database_control | 本库安装 UUID、SQL schema ABI、缓存 fence 前缀、active/paused/stopped、generation/sealed/reload |
| target | 不可改 endpoint 身份、TLS/凭据引用、池和投递选项、退休状态 |
| runtime | 每目标 slot、开关、generation/sealed、epoch/writer_epoch/sealed_epoch、backoff、错误、累计指标、resync_required |
| script / projector_version / policy / projector | 版本化模板/函数签名与 guard、角色名称/目标/前缀策略快照、当前激活 revision |
| quota_policy / retention_policy | 显式容量/overflow/最短保留和 applied/retired 窗口；空行表示默认 |
| access_policy / security_policy | 显式跨主体读票角色、授权主体模式和隐私模式 |
| outbox_active | `(target,seq)` 主键、版本/策略、逻辑键/owner、pending/retry/dead、尝试/错误、成本 |
| dirty_set | 逻辑键主键、dirty_gen、版本/策略、状态/尝试/成本 |
| terminal_partition_inserts / terminal_partition_deletes | 独立的 ACK 插入计数 / 按固定 PGPROC 槽累计的删除计数，不参与逻辑配置 dump |
| terminal_partition_counts / resync_state | 两份账本的日分区净计数视图 / 一目标一行的持久重建请求，均不参与逻辑配置 dump |
| receipt_terminal | 按 terminal_at 的 UTC 日 RANGE 分区，applied/retired、owner、原因，无 logical key/payload |
| budget | 共享原子使用量与持久配置的兼容监控视图，已无 escrow 行锁 |
| dead_letter | 脱敏逐票死信；无原始逻辑键 |
| dead_letter_detail / dirty_dead_letter | 管理员专用详情 |

outbox 的 `ready`、`oldest_pending`、`identity_order` 和 `receipt_turn` 索引覆盖 pending/retry，`dead_items` 覆盖 dead。dirty 的 `dirty_ready` 定位已到重试时间的工作，`dirty_turn` 按目标、轮次时间、投影和逻辑键排序。terminal 每个日分区有主键 `(target,seq,terminal_at)`、到期索引 `(state,terminal_at)` 和保留时间索引 `(target,terminal_at)`。同一张票只生成一次终态依赖受控的状态迁移和全局非循环序列。消费者不得直接写原表或重设序列。

逻辑 dump **仅**包含 target、retention_policy、quota_policy、access_policy、security_policy、script、projector_version、policy、projector；全新安装与 SQL 升级路径的 `extconfig` 必须完全一致，不得包含终态账本、`terminal_partition_counts` 或 `resync_state`。运行身份、控制意图、runtime、outbox、dirty、回执/分区数据均不作为跨库回执恢复。动态分区登记为扩展成员，避免被当成普通消费者表 dump；清理先移出扩展成员再 DROP。恢复默认 inert、新身份，需显式回填/启用。物理备份/PITR 保留 logged 状态，但仍受 PG WAL/复制/同步提交本身的持久性保证，不能让旧备份回执成为新权威。

## 5. 目标、连接、凭据与缓存模式

### 5.1 已发布的多目标配置

每个业务库在自己的 `redis_async.target` 中登记最多 **16 个未退休目标**，已停用的目标也占名额。`redis_async.configure_target(...)` 保存名字、host、port、Redis DB、TLS 身份及凭据引用。`set_target_pool` 和 `set_target_options` 修改同一目标的配置。各目标有自己的连接池、generation、重试和确认状态。`pg_redis_async.databases` 只决定 launcher 可以为哪些 PostgreSQL 数据库启动 sender。目标名字只在当前业务库解析。

同名同配置幂等。改 endpoint 使用新名，消费者回填并显式处理旧票。host 及默认 TLS server name 小写，不猜测 DNS 别名是否指向同一 keyspace。`credentials_ref` 和 `ca_ref` 在 `pg_redis_async.credentials_file` 指定的文件内解析。0.0.2 没有 `add_destination` 或独立的 Redis 用户名、密码 GUC。

凭据绝对路径，跟随 secret symlink 后 fstat：PG OS UID、普通文件、0400/0600、≤1 MiB。密码及原始 secret 字节在析构时覆写；不记录秘密。支持 username/password、单参数 AUTH、mTLS certificate/key、定制/公开根 CA；明文显式配置，不降级。材料摘要/TLS config 按目标缓存，只有 `_secret` 提交后才更新内存 cache；只轮换受影响目标。

每目标 bb8 池：默认 min/max 1/1，min 为尽力维护的空闲数；max 含借出。超出 min 空闲 60 秒、5 秒维护周期。初次连接提交 PG 新 epoch，再安装 Redis fence；备用连接只校验该 token。checkout 不额外检查 fence，实际写 Lua 原子检查；按需/后台补连失败通过保留首个错误的通知唤醒等待借用者，不依赖 bb8 后台错误转发为 `RunError::User`，仅真实池等待超时记录 pool_checkout_timeout。失败随池代次重建清除，维护周期再次观察同一已锁存错误不重复失效 DNS。COMMAND INFO 能力缓存至连接结束。DNS 每个 runtime slot 单飞并跨目标替换保留解析器，缓存同时绑定 host/port，32 地址上限、30 秒缓存、交错 IPv6/IPv4 并有界竞速；目标首次连接失败、整池关闭与 Peer reset 均失效 DNS 缓存，正在执行的阻塞解析仍先完成，随后丢弃过期结果并重新解析；退役目标的未结束解析仍占自己的 slot，替换不能累积阻塞线程挤占其他目标。

默认 strict_persistent：管理员预置 20 位零 token，无 TTL，必须保留；每次 epoch 安装要求新值更大。Lua fence GET 的 ACL/基础设施错误保留原错误，不合并为 fenced。

`eviction_check` 为 strict / best_effort / disabled；strict 默认要求 CONFIG 成功，持久 fence 接受 noeviction/volatile-*。best_effort 仅将 CONFIG ACL/命令不可用降为可观察警告，已知危险策略仍拒绝。disabled 不证明 fence 安全。

auto_bootstrap_cache 显式弱保证：缺 fence 可 NX 初始化时间戳/UUID/epoch token，另以保留前缀下的 `<fence>:cold` 记录 bootstrap 见证；重连回复携带见证，PG 持久记住最后观察值，安装回复丢失后重试仍能发现同一次冷启动。曾有 writer/已应用工作的目标观察到新见证时置 resync_required；fail_open_resync 也置重建请求。普通重连、轮换和重新启用不置位，acknowledge_resync 清告警但保留见证。当前池 cold 计数与持久 cold 总数分开。切换 fence_mode 要先暂停并确认封印：strict -> cache 可直接替换已封印的 20 位旧 token；cache -> strict 需隔离旧 writer 后显式持久 reseed，否则返回 fence_mode_mismatch。允许临时/allkeys Redis，但完整 keyspace 丢失时不能提供持久模式相同的迟到写保证；消费者完整重建后确认。

<a name="database-destinations"></a>

### 5.2 提案：在业务库内注册 Redis 目标

管理员连接业务库后，用 `redis_async.add_destination(name text, config jsonb) RETURNS void` 一次登记一个 Redis 目标。`destination` 与现有 SQL 中的 `target` 是同一身份。端点、池、投递选项和凭据都归本库的 `redis_async` schema 管理。使用该接口无需配置 Redis GUC、凭据文件或执行 SIGHUP。两个业务库可各自使用 `east` 这个名字。若两库写入同一个 Redis keyspace，消费者仍须隔离业务键前缀。

| `config` 字段 | 契约 |
| --- | --- |
| `host`、`port`、`db` | `host` 必填。`port` 默认 6379，`db` 是 Redis 逻辑库号，默认 0。名称、地址和范围沿用 `configure_target` 的校验。 |
| `tls_mode`、`tls_server_name` | 默认 `verify_full`，按 `host` 验证服务端身份。明文连接须显式选 `disabled`。 |
| `min_pool_size`、`max_pool_size`、`options` | 池默认 1/1，沿用 `set_target_pool` 的范围 `0 ≤ min ≤ max ≤ 32` 且 `max ≥ 1`。`options` 仅接受 `set_target_options` 已定义的字段，按最终池大小校验并发上限。 |
| `security` | 必填对象。`auth: "acl"` 要求非空 `username` 和 `password`，发送双参数 AUTH。`auth: "password"` 要求非空密码并省略用户名，发送单参数 AUTH。`auth: "none"` 显式跳过 AUTH。仅在 `verify_full` 下可提供 PEM 格式的 `ca_certificate` 或成对的 `client_certificate`、`client_key`，两者可同时提供。未指定自定义 CA 时使用现有受信根。 |

字段类型错误、未知字段、与模式冲突的字段或不完整的安全材料在写入前拒绝。`credentials_ref` 和 `ca_ref` 仅属于文件接口。注册不访问 Redis。目标行、私有凭据、运行槽与配额在同一个事务内创建，均服从 savepoint 和顶层回滚。新目标以停用状态创建。同名且规范化后的完整配置相同，重复注册成功并保留原启停状态和代次。同名异配置、复用已退休名称，或另一个未退休名称已占用相同 `(host,port,db)` 时，返回冲突。注册不能替换端点或轮换凭据。

下面两条参数化语句在同一业务库执行。客户端分别给各自的 `$1` 绑定该目标的密码。

```sql
SELECT redis_async.add_destination('east', jsonb_build_object(
  'host', 'redis-a.example.net', 'db', 2,
  'security', jsonb_build_object('auth', 'acl', 'username', 'east_writer', 'password', $1::text)));

SELECT redis_async.add_destination('west', jsonb_build_object(
  'host', 'redis-b.example.net', 'db', 5,
  'security', jsonb_build_object('auth', 'acl', 'username', 'west_writer', 'password', $1::text)));
```

注册投影 `product` 并授权两个目标后，管理员按第 5.1 节准备 fence，调用现有的 `set_enabled` 启用各目标，再用 `set_database_delivery(true)` 启用本库投递。业务事务按名字选择目标。下面两次调用可与业务 DML 一起提交。只有 `west` 产生精确回执。

```sql
SELECT redis_async.mark_dirty('east', 'product', '42');
SELECT redis_async.enqueue('west', 'product', '42');
```

**轮换与兼容。** 拟议的 `redis_async.set_destination_security(name text, security jsonb) RETURNS redis_async.control_token` 接受上表中完整的 `security` 对象。管理员可轮换材料，也可用它将指定的文件目标显式切换到库内凭据，保留队列、票和投影策略。未迁移的文件目标继续使用原引用及 `rotate_target_security`。旧接口不得改写已切换目标的凭据来源。修改 host、port、Redis DB、TLS 校验模式或服务名仍须注册新名字并按目标回填。

相同来源和相同材料的重复设置保留原池。实际变更与该目标的 generation 一起提交，回滚保留原认证及连接。返回的控制 token 标识这次配置的目标和代次。提交后 sender 丢弃旧池，旧代次回复不能取得 ACK。此时仍可能有旧请求在途，直到新连接按配置完成认证、SELECT 并安装新 epoch 的 fence，Redis 才会拒绝旧 token 的迟到写。运维方可用新代次一次实际写入的精确回执确认切换，再撤销旧凭据。认证失败只让该目标退避，未确认工作保留，其他目标继续。修正后即使无新业务写入也会重试。缺少材料或 AUTH 失败均不得改走文件、匿名连接或另一目标。

**存储、权限与恢复。** `redis_async.target` 保留可导出的非敏感元数据，包括凭据来源。库内凭据写入以目标为外键的扩展私有表。注册和轮换默认仅扩展所有者可调用，可向受信配置角色授予 EXECUTE。接口只写入材料，不返回密码或私钥。原生 sender 在投影之外，按本库、目标和当前代次取材。消费者投影与 sender 使用同一 SQL 角色，因此不能授予该角色私表 SELECT 或可从 SQL 调用的通用取密函数。`_settings()`、`stats()` 和错误详情只列出允许暴露的字段，不序列化整份输入或私表行。客户端需绑定参数，并在配置连接、代理及审计日志中关闭参数值记录，包括错误日志。

私表是扩展成员，不登记为 `pg_extension_config_dump` 配置表。普通 `pg_dump` 带走端点和凭据来源，逻辑恢复后新库保持暂停、目标停用。管理员须为库内目标重新提交安全配置，准备新安装的 fence 后显式启用，缺失材料时不得发送。目标安全退休时在同一事务删除私有材料，保留名称和已有回执的归属。物理备份、WAL 和副本仍可能保留历史材料，能读取这些数据的管理角色属于凭据信任边界。

**待决定**的是库内凭据是否要求使用外部托管密钥加密，以及采用该方案时密钥如何恢复与轮换。对应的判据见[数据库级目标验收用例](../acceptance.md#destination-cases)。

## 6. 原生 worker 与调度

launcher 使用无数据库绑定的 PostgreSQL backend，只扫描共享 `pg_database`，用 `RecoveryInProgress()` 判断 recovery；不保持任何模板库或维护库连接。缺失/模板/不可连接库逐条跳过，recovery 不 fork sender。资格失败每数据库退避 1–60 秒，只由 SIGHUP 或独立的显式 start generation 重置；普通 DML/ACK 的 change generation 不重置。无资格库不能用持续写入制造 fork storm。REG 和 hot 槽在数据库删除后回收；资格失败/worker slot 不足限频可观测。

一个数据库最多一个持 advisory lock 的 sender。PG15/16 完成连接后立即降为 NOLOGIN sender，后续 PG 事务包 security-restricted context；PG17–19 使用 NOLOGIN 连接标志。配置 sender_role，拒绝高权限/可继承高权限角色。schema ABI（当前 2）决定库/SQL 协作，不精确匹配 Cargo 版本字符串。

SPI 和投影只在 PG 主线程。独立 OS 线程驱动 Tokio、TLS、DNS、连接 driver、bb8 维护；所有 PG 异步信号在 I/O/DNS 线程屏蔽，特别是 SIGALRM 不得在那里执行 PG handler。work/result channel 有界（各 1,024），完成通过 Unix self-pipe 唤醒 WaitLatchOrSocket；任何网络线程不得调用 PG C API。退出/异常时取消网络任务并关闭池所有 driver，包括迟到补连。

默认每目标取 32 个身份、128 行。候选窗口最多 512 行，逐票和 dirty 各取最多 256 行。受旧 revision 阻挡的工作和在途身份在各自 LIMIT 之前过滤。每目标 `max_inflight_batches` 默认 1，上限为 `max_pool_size`，在途批次之间的逻辑身份和物理键（含版本键）须互斥。目标各有网络池，共用本库的 PG 投影、ACK、WAL 和磁盘资源。ACK 后可立即再派发。短暂 deferred 的目标仍计入 due_work，sender 按活跃上限 50 ms 和最近截止时间等待，空闲上限为 250 ms。

sender 在每个目标的轮次前以及最后一个轮次后处理已返回的 Redis 回复。至少两个目标已启用且未处于网络退避时，单批投影的软预算为 16 ms。超预算的目标等候本批实际投影时长后再取下一批，等候上限 250 ms。单次正在执行的投影仍受自身超时约束。健康目标的实际延迟由 B05 测量。

两种来源在各自的 256 行上限之前先按轮次时间排序。逐票工作取创建时间与下次尝试时间的较晚者；dirty 工作还考虑上次取得服务的时间。旧 dirty 投影成功但 `dirty_gen` 已推进时，ACK 只更新 `last_served_at`，使其他已就绪的键得到机会。投影版本顺序、重试截止和在途物理键互斥继续适用。

选批时，sender 按目标、投影和逻辑键从票据索引读取最早的 pending/retry revision，并按主键查找同一身份的 dirty 行。未来才到期的旧 retry 也会阻挡新 revision。只有选批函数优先采用有序索引，业务查询和投影沿用调用方的规划设置。

超额库只为 dirty hint 或周期探测轮转，要求现有 sender 排空已派发 batch 后退出，不用 5 秒 SIGTERM 轮转。提交 hint 防丢唤醒，周期 sweep/30 秒探测保证启动、重启、恢复无新写入也会发现积压。暂停/停止的 sealing 与普通公平 drain 分离，不能用“进程退出”冒充封印。

## 7. 只读投影与计划

注册要求版本函数 STABLE、invoker、非临时消费者 schema、`(text,jsonb)->jsonb`、固定无 `$user`/pg_temp 的 search_path。sender 执行在 READ ONLY READ COMMITTED，pg_catalog 执行路径，消费者自己的固定 path 负责其引用安全。每个身份单独使用异常子事务和投影超时，默认 100 ms。单目标就绪时批软预算为 500 ms，多目标就绪时为 16 ms。sender 在开始每个身份前检查批预算，已开始的身份可以用完自身超时，延后的身份保留原尝试次数。

context 有 target/version/当次 projection_time，非提交序号或秘密。guard 默认 none；canonical 模式显式散列函数体、语言、签名/返回值和 proconfig，不用 pg_get_functiondef 排版/OID。canonical 仍需验证实际逻辑恢复和 major 迁移的语义兼容性；不宣称任意重写函数仍同摘要。

稳定错误码：projector_missing、projector_digest_mismatch、projector_permission_denied、projector_timeout、projector_sql_error、projector_null_output、projector_output_too_large、plan_schema_invalid、plan_prefix_forbidden、plan_limit_exceeded、script_not_allowed。配置错误另计 config_errors、限频高优先警告；日志不含 SQL payload/键/秘密。

计划词汇和 JSON 示例见 README。支持 set、json_set/path、json_del、delete/unlink、hset/hdel、sadd/srem、zadd/zrem、受限 script；min_version 为明确的十进制版本串比较/写入，入参与 Redis 既有值都必须规范化前导零后再比较，消费者独占版本键并确保可重试。json_set 子路径更新需明确保留或显式修改外层键 TTL，避免无意移除过期时间。模板仅允许固定命令语法，不上传任意 Lua。编译校验所有业务/模板/版本键前缀，拒绝内部 fence 前缀。

扁平 RESP：token、operation count、version key/value、重复 opcode/key-index/argc/args。去重 KEYS；相对 SET PX，绝对 SET + PEXPIREAT 在同一 Lua 组执行，不隐含要求 PXAT；KEEP TTL 为显式 keep，PERSIST 为显式 persist。JSON 子路径 none/keep 保留外层 TTL，根 JSON none 移除 TTL。编译增量计 RESP 长度，单 batch 1 MiB；每计划 128 操作、512 展开命令、每命令 512 参数、256 KiB 投影、1,024 字节逻辑键。空 noop 可本地确认，noop_verify_fence 可要求 Redis。

每身份一个 fenced EVALSHA 原子组，多个身份 pipeline。逐条保留并判断 ServerError；一组成功可以独立 ACK，即使另组失败。pipeline 不是原子事务，Lua 原子执行也不回滚已发生的写；部分执行后的幂等修复是准入前提。NOSCRIPT/未知回复作目标不确定故障并重建会话，不能把发包/写 socket 当成功。

## 8. 故障、ACK 与控制

SQL 更新均检查提交结果。ACK/net/secret/poison 事务失败时不改变已确认状态、不提前更新内存凭据，局部 50–250 ms 退避并取消不确定池。网络 task panic 转稳定 network_task_panic；内部 metadata 不用未保护 expect 杀 sender。SPI abort 计数可观测。

目标级错误包括网络/超时/LOADING/OOM/READONLY/MISCONF/NOAUTH/NOPERM/maxclients/CROSSSLOT、Lua ERR 包裹的同类和未知代理错误；保持 pending/retry、目标 0.1–30 秒抖动指数退避，不增事件 poison 次数。确定事件 allowlist（如 WRONGTYPE、非法参数/版本类型、缺能力和投影错误）按身份退避，默认 10 次 dead。错目标/认证/ACL 不降级、不暗换服务器。

控制 token 精确安装 UUID/DB OID/target/generation/action；旧 token 被新控制 supersede。暂停不再取新 batch，只有有效网络 barrier 隔离旧获准 writer 后才 sealed；已安全 paused 且 writer_epoch=sealed_epoch 的配置变化沿用 sealed。无 worker advisory lock、无尚未封印的 granted writer 时可 SQL 离线 seal。stop 已提交跨重启持久，start 显式恢复。sender 在读取设置前采样独立 start generation，退出置 stopped 时在 REG 锁内复核；并发提交的新 start 不能被旧 stop 快照覆盖。

`retire_receipts`、`retire_dirty` 要求目标已暂停并封印，理由为短审计码。`retire_target` 要求 READ COMMITTED，在检查队列之前锁定控制行和目标行。两种准入都要取得目标的 `FOR KEY SHARE` 锁，退休操作等到在途写事务结束后，才用新快照核对两张工作表并决定是否释放 slot。REPEATABLE READ 和 SERIALIZABLE 在变更前收到 `25001`。业务事务可在配额初始化后使用固定快照。已退休名称保留给原目标，新目标回填和读侧切换由消费者负责。

## 9. 原子配额、retention 与清理

共享容量包含 active rows/bytes、已预留终态数（active receipt + retained terminal）。状态统计也在共享原子中，以实际 statement transition tables 聚合记账，避免 UPDATE 的 EvalPlanQual 重算造成重复计数；整分区 DROP 单独聚合。按 DB OID/extension OID/作用域索引，不依赖 16 桶，普通写事务无 budget 行锁。backend 缓存槽位置，热路径不反复取全局 LWLock。共享 scope 固定上限 4,096、数据库 hint/wait 槽 64；耗尽需运维容量处理，不能承诺无界。

新目标在 configure_target 内初始化，并登记 scope 的事务/subxid 所有权；顶层或 savepoint 回滚在撤销预留后按代次回收，提交后保留。重启或逻辑恢复后，所有准入/确认/清理入口在修改行前通过短暂的库级 session advisory 重建屏障：从 READ COMMITTED 的活跃行和事务性日计数重建未就绪 scope，先发布各目标、最后发布库 ready；函数正常返回及异常均释放屏障，不持有队列表写锁到业务提交，也不执行行锁升级。固定快照事务首次使用前应先在 READ COMMITTED 完成初始化。正向容量以 CAS 立即预留，失败返回各维度位掩码（active_rows=1、active_bytes=2、terminal=4），并撤销本次所有成功维度；库和目标独立尝试后，只要一个失败，就立即撤销另一个成功作用域的预留。abort/savepoint 撤销正向预留，删除的负向 credits 提交后才供其他事务复用。管理员先锁 database_control 再读/合并部分限额，避免旧快照覆盖其他字段；降低限额先发布再检查用量，准入复核各维度本次 CAS 的 after 值，不读取随后混入其他事务私有 credits 的全局总数；零增量维度不占新容量。增加仅提交后对其他事务生效，同一事务多次修改只发布各 scope 最后存活的配置，不能短暂公布已被覆盖的中间提额；savepoint/top-level 回滚恢复原限额。普通写入无 budget/队列表串行锁。terminal_bytes 至少 256，不截断为零条终态容量。状态增量按 subxid/scope 合并。scope/cache 有代次，DROP EXTENSION 提交后回收旧 extension OID，launcher 回收已删除数据库的 scope 与 hot/REG 槽；过期 backend cache 不可指向重新分配的计数器。公开的配额就绪标志位于 stats 返回的 `limits->'quota'->>'ready'`；其为 false 不证明无积压。

默认目标 65,536 / DB 262,144 活跃行、每行估算字节 1,536、终态预留 4 倍；硬配额不能替代实际磁盘/WAL/bloat 预算。逐票严格保留需要按写入率×保留期规划；dirty 模式更适合无逐次屏障的热点。

显式 overflow：backpressure（53000，默认）、evict_oldest_applied（仅当终态不足、双方活跃行/字节可满足且**全部失败作用域**均允许淘汰时，过最短保留 floor 的成功证明可提前 unknown；优先当前目标，仅在目标容量已满足而库级终态仍不足且库级开启淘汰时跨目标回退；合计 64–1,000 行、FOR UPDATE SKIP LOCKED、每行遵守所属目标及库级 floor；淘汰只更新删除账本，不锁 ACK 插入计数行；试探性淘汰在异常子事务内执行，重试不成功即整体回滚，并在回滚后重新尝试容量以决定结果）、fail_open_resync（独立、有界 resync_state 持久请求重建，观测合并为 resync_required；省略新工作，批空票/标量 NULL）。目标无 quota_policy 行时继承库级 overflow 与 `minimum_retention`；已有行保留自身策略，configure_limits 首次创建行时复制当时的有效策略。仅失败作用域参与决策；仅目标不足时显式目标策略优先；多个作用域同时不足时，全部失败作用域均须授权对应退化（全为 evict_oldest_applied 才可淘汰，全为 fail_open_resync 才可省略，任一失败作用域为 backpressure 时抛 53000）。通过的一方不能授权或否决另一方的淘汰或 fail-open；淘汰后仍失败的 evict 作用域按 backpressure 处理。后台 90% 终态水位清理独立于单次准入，库级 sweep 包含退休目标且遵守其 floor；目标级 sweep 只检查本目标水位。pending/dead 不因 overflow 删除；消费者监控/重建，不得伪 ACK。dirty 已有热点行仍更新，新增不同键可在 fail-open 时省略。

applied 默认保留 24h，retired 默认 168h。每库可配置正、有限且无年月的固定时长，天按 24h 计算。缩短立即作用于已有证明，延长只影响仍保留的证明。行清理初始 1,000 行，可增长到 10,000 行，共享默认 50 ms 软预算。每批为两种状态各预留一半额度，按各自截止时间从最早到期的记录开始，跳过已被锁定的行。一次清理达到初始批量的一半时，sender 在约 25 ms 后可再次清理，否则间隔约 1 秒。在 500 票/秒下，24h 仅已确认票就需要 4,320 万个终态槽。目标和数据库都要按行数和每槽 256 逻辑字节配置，并另计容量余量和实际磁盘。

同一批次的成功票按精确 ID 生成回执，共用一个分区时间戳，同时保留各自的 `noop` 原因。释放的活跃配额取决于实际移除的行。混合 ACK 和写入端按相同的投影、逻辑键顺序锁定 dirty 行，只有捕获的代次仍相符时才删除。共享配额跳过零状态增量。卸载守卫依次对 `outbox_active` 和 `dirty_set` 取得排他表锁，再用新快照检查两条准入路径。升级旧结构时只锁当时存在的工作表。

`_ensure_terminal_partition` 独立建空表、加已验证范围 CHECK 后 ATTACH。sender 用独立维护事务预建今日/次日分区；整区回收使用 NOWAIT 父/子锁，忙则跳过 DDL、继续有界行清理。维护不进入 ACK/_clean 事务、不使用全库 ACK advisory 锁；独立短维护事务适配 SPI，代价是忙表下整区 DROP 延后。ledger 用 statement transition tables 按 day/target 聚合插入；删除另按 day/target/固定 PGPROC slot 累加，规模受分区、目标与 PostgreSQL 进程容量约束，不按 PID 或事务数无限追加；同一 slot 的后继 backend 只在前驱退出后使用，原事务已结束。净计数视图合并两份账本。完整过期分区按净计数释放共享配额后移出扩展并 DROP，并删除对应的两份账本，不扫描堆行。pending/retry/dead 永不年龄清理。sender 停止后不后台清理，管理员可显式 _clean；_maintain_partitions 是所有者/原生 sender 的维护入口。

## 10. 权限、唤醒与可观测性

配置/管理默认扩展所有者；应用只授 schema USAGE 和所需 API EXECUTE。sender 通过受限的 definer `_settings()` 接口读取 schema ABI 与配置，不授予其控制表原始 SELECT。策略角色存名称，drop role 后无效角色不授权。默认 session 授权；effective 显式使用外层 SET ROLE 身份，不把 SECURITY DEFINER 扩展所有者当调用者。grant_receipt_reader 显式跨主体，默认隐私 unknown；选择 error 会泄露存在/归属差异，需明确接受。

sender 工作、精确回执和控制状态各有独立通知。等待端先登记完整的 `(target,seq)` 集合，再读取通知代次和状态，重置 latch 后复核代次再挂起。回执提交后只通知匹配的等待者；整区删除按目标通知。每个 backend 的兴趣集合上限为 1,024 票，成功返回、取消及事务回滚均会释放登记。状态取自一次新快照，包含所有者检查和动态分区查询。普通入队和空清理不增加回执通知代次。`_seal`、`_db_seal` 和 sender 释放锁退出会通知控制等待者。每库最多 64 个等待者，兜底重查间隔至多 1 秒。

stats 计数从原子共享读；最老 pending/retained 用索引定位（SQL min 仍受 planner 选择影响）。total_applied 统计完成的逐票义务及成功清除的 dirty 行；total_coalesced 包含合并票和被成功清除的额外 dirty generation，不等于精确网络包节省数。显示配置池与约每秒采样 live 总/闲/借出数、最近投影/Redis 延迟、apply/coalesced/batches/reconnects/clean/config_errors/SPI abort、互斥的 enqueue-to-ACK 桶。后者包括事务打开时间，不能冒称精确 commit-to-ACK p95；基准从客户端另采提交到确认。cleanup/SPI abort 累计计数在 postmaster 生命周期内有效，其他持久计数跨重启；池 cold/eviction 警告计数随池重建重置，durable resync_required 不自动清除。pg_monitor 不读取原始逻辑键或集群 allowlist；详细 dead 视图仅管理员。

公开监控的 `limits->>'active_rows'` 是配置上限，`limits->'quota'->>'active_rows'` 是实际预留用量，包含开放事务；stats 没有顶层 active_rows 列。pending/retry/dead 列分别描述工作状态，不将配置上限用作当前用量。R22 对实际预留、公开 pending 和嵌套 quota 分别断言，避免验收脚本与接口形状漂移。

原生 worker 每次事务提交/中止后在事务外调用 PostgreSQL `pgstat_report_stat(false)`；周期性空闲 sweep 也走该路径，采用 PostgreSQL 自身的统计节流，不能依赖进程退出刷新累计 DML/WAL 统计。终态只由 sender 写入时，autovacuum/autoanalyze 仍须看到插入、删除及修改计数；共享配额计数不替代 PostgreSQL 关系统计。A34 使用真实 sender 与 autovacuum 验证此契约。

## 11. 升级、恢复与发布边界

schema ABI 2 独立于包版本。兼容的 additive UPDATE 可保留 pending/retry/dead/终态，但要求暂停封印、sender 停止/移出 allowlist、advisory 独占和 admission 锁。0.0.2 提供从已发布 0.0.1 的单跳 `pg_redis_async--0.0.1--0.0.2.sql` 升级，由 generate_upgrade.py 从权威 SQL 源生成，包含 pool/retention、角色名称、配额配置、双账本和 terminal 分区迁移，不依赖未发布的中间版本；凡返回类型或参数名变化的内部函数（如 `_seal`、`_finish`）须先 `DROP FUNCTION` 再重建并由末尾授权脚本恢复权限（见 `F-35`）。由旧 `budget` 迁移出的既有目标会落盘显式 `quota_policy` 行（默认 `backpressure`），后续不会自动继承库级 overflow 变更，需按需显式调整。须校验 extconfig 与全新安装完全一致。旧版本不含 resync_state：先保留旧库 pending/dead/终态再升级，升级后注入运行态重建请求，再验证逻辑 dump/restore 不携带该状态。既有 projector 缺少固定 search_path 时明确拒绝并给出修复提示；动态库替换仍须 PG 停机。二进制兼容性、所有 major 构建/迁移需按验收矩阵实际执行；源码存在不构成已通过。

DROP EXTENSION 或删除扩展 schema 前，旧 writer 须已封印、sender 已停止并移出 allowlist。卸载守卫须覆盖逐票与 dirty 两种准入，在锁后可见的最新已提交状态下确认两表为空。固定快照下能漏掉工作的卸载请求须安全失败（F-44）。物理 promotion 前必须由运维硬隔离旧 PG 主机。

## 12. 验收与未验证边界

A01–A34/P01–P06 与评审 R01–R25/B01–B06 的唯一测试要求在 [acceptance.md](../acceptance.md)。源码含 native/pgTAP、真实双 Redis/并发/进程故障与基准入口；执行结果保留在对应源码提交和 payload 校验和的 CI/任务产物中。Linux 原生/模拟、PG15–19、managed Redis/mTLS、配额回调与升级兼容性均要用实际执行结果判断；自动化通过不代表同一用例的全部分支或性能目标均已满足。

性能预算按 [验收要求](../acceptance.md) 的负载分别评定。按目标记录计划到达、实际提交、窗口内完成、积压与排空，区分业务更新次数、Redis 执行次数和成功清除的 dirty 身份。B06 的 `<5 ms` 从 ACK 在 PG 提交可见后计时，表中的 `terminal_at` 早于提交，只作辅助观测。B03 用 5 秒保留期观察真实 sender 清理较早的回执、保留较晚的回执，并在持续写入时测量预置积压的清理速率。1 小时和 24 小时策略的精确截止边界用预置时间戳验证。
