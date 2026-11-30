<p align="center">
  <img src="assets/logo/pg-redis-async-512.png" alt="pg_redis_async 标志" width="160" height="160">
</p>

# pg_redis_async

[English](README.md) | [设计规格](docs/design/pg_redis_async.md) | [验收要求](docs/acceptance.md)

> **早期 Beta 阶段，不适合生产环境使用。** 仅用于开发、测试和评估，接口与行为可能变更。

由 PostgreSQL 原生后台进程投递的事务性 Redis outbox。

业务事务只记录“哪个对象需要刷新”。提交后，sender 用已注册的 SQL 投影读取最新已提交状态，向各个显式指定的 Redis 目标投递。业务提交不等待 Redis 网络响应。

- logged 队列与业务 DML 同提交，支持回滚和 savepoint。
- `(target, seq)` 精确回执，提交后可以换连接等待。
- 每个目标独立连接池，可配置 min/max、TLS 校验、超时与退避。
- 至少一次投递，Redis 会话屏障阻止旧请求迟到覆盖。
- 有限配额、逐目标死信、原票重放、暂停和持久停机。

消费者负责业务表、触发器、路由、缓存键和上线策略。扩展只投递显式入队的目标，无需独立应用 worker。

## 什么时候使用？

当 PostgreSQL 是数据权威源，并且希望**减少业务代码维护 dirty cache（脏缓存）的负担**时，可以考虑 `pg_redis_async`。源数据变化会使相关缓存过时；即使 Redis 不可用，或应用在数据库提交后退出，这些对象需要刷新或删除的义务也应保留下来。

如果在 API、后台任务和脚本里分别维护这个生命周期，就要重复处理提交回调、重试 worker、恢复补偿、连接池和逐目标完成状态。本扩展让消费者在业务事务内记录 dirty logical key，由 PostgreSQL 原生 worker 通过 SQL 投影读取最新已提交状态，直接更新指定 Redis 目标并保存精确回执。重试、死信、重放和暂停统一按同一套投递语义处理。

适合以下情况：

- Redis 数据可从 PostgreSQL 重建，刷新或删除可表达为幂等的当前状态投影。
- 希望 API、任务、SQL 脚本等写入路径共用 dirty-key 契约，通过数据库触发器或显式 enqueue 接入，由 PostgreSQL 管理投递。
- 接受缓存异步收敛，同时需要查询或等待某笔已提交变更的准确结果，让业务提交无需等待 Redis 网络。
- 需要投递到多个独立 Redis 目标，并分别处理故障重试和完成确认。

### 与现有 PostgreSQL/Redis 扩展的关系

SQL 访问和消息投递能解决其中一部分问题；针对 dirty cache，提交后刷新及故障恢复的完整生命周期通常仍需额外组装。下面按各项目公开文档中的接口定位比较：

| 方案 | 公开接口的侧重点 | 用于 dirty cache 时仍需补充的部分 |
| --- | --- | --- |
| [redis_fdw](https://github.com/pg-redis-fdw/redis_fdw#limitations) | 通过外部表查询或写入 Redis；Redis 写入不会随 PostgreSQL 事务回滚 | 提交后可恢复的刷新义务、后台重试和缓存应用确认 |
| [pg_redis_pubsub](https://github.com/brettlaforge/pg_redis_pubsub#usage) | 从 SQL 或触发器向 Redis channel 发布消息 | 订阅者执行缓存更新，并实现恢复及完成追踪；发布成功本身不代表缓存已刷新 |
| [ulak](https://github.com/zeybek/ulak#why-ulak) 及其 [Redis 适配器](https://github.com/zeybek/ulak/wiki/Protocol-Redis) | 事务性 outbox、原生 worker、重试和死信；通过 Streams `XADD` 投递到 Redis | 缓存消费者将消息转换为最新状态投影，再执行 Redis 替换或删除 |
| `pg_redis_async` | 事务性 dirty key、最新状态 SQL 投影，以及直接刷新/删除 Redis 的投递闭环 | 定义业务键映射、依赖展开、投影/TTL 和读侧缓存策略 |

本扩展希望把 dirty cache 的投递生命周期集中到 PostgreSQL 插件中，减轻围绕这些基础能力重复编写维护代码的负担。哪些关联对象变脏、读请求如何填充或绕过缓存、其他写入者如何协调，仍由消费者定义。投递是最终一致、至少一次，适用于可重建的当前状态缓存；需要完整历史事件或跨系统同步原子提交的场景，应选择相应的集成契约。

## 安装

| 组件 | 要求 |
| --- | --- |
| PostgreSQL | **15.10+ / 16.6+ / 17.2+ / 18.7+ / 19.x**，构建与运行 major 一致 |
| Rust / pgrx | 源码构建使用 **1.99.1 / 0.20.1** |
| Redis | redis-rs 支持的版本/协议，显式指定独立可写 endpoint |
| 其他 PostgreSQL 扩展 | 无 |

没有硬编码 Redis 最低版本，客户端兼容范围见 [redis-rs](https://docs.rs/redis/1.8.0/redis/)。需要自行核对实际服务器的命令、模块与 ACL；例如 JSON 操作需要 `JSON.SET` / `JSON.DEL` 能力。Redis 8.12.0 只是测试夹具，不是最低要求。不实现 Cluster/Sentinel 拓扑发现。

[GitHub Releases](https://github.com/aiyou178/pg_redis_async/releases) 提供 Ubuntu 24.04（glibc 2.39+）、Linux amd64/arm64 的各 PG major 独立 DEB 和归档，选择匹配的包安装：

```sh
sudo dpkg -i postgresql-18-pg-redis-async_<version>_amd64.deb
# 或解压匹配的归档，运行其中的 install.sh。
```

在现有 `shared_preload_libraries` 中加入 `pg_redis_async`，保留其他条目并重启 PG。集群管理员创建受限角色，再在**当前业务数据库**安装：

```sql
CREATE ROLE redis_async_sender NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
SELECT current_database();
CREATE EXTENSION pg_redis_async;
```

不为 sender 授予高权限角色成员资格。可在启动前用 `pg_redis_async.sender_role` 指定其他已配置的 NOLOGIN 角色，安装与 worker 使用同一名称。扩展不创建或修改集群角色。launcher 额外占一个 worker 槽，`pg_redis_async.max_workers` 默认允许 4 个 sender；应在 `max_worker_processes` 留足预算。

### 当前业务库、redis_async schema 与 outbox 的关系

**不需要单独建立投递数据库。** 假设现有业务库名为 `appdb`：

```text
appdb
├── demo.product                  消费者业务源表
└── redis_async                   固定扩展 schema
    ├── outbox_active             logged 的逐票 pending/retry/dead 工作
    ├── dirty_set                 logged 的合并脏逻辑键
    ├── receipt_terminal          分区的 applied/retired 回执
    └── target / runtime / ...    扩展配置与运行状态
```

业务 DML 与 enqueue/mark-dirty 在**同一个数据库、同一事务**中跨 schema 执行，一起提交或回滚，savepoint 也一致。sender 连接 `appdb` 读取工作和消费者投影。消费者通过 SQL API 操作，直接修改 outbox 会绕过授权和记账。不同 PG 数据库各自维护队列、回执和 worker。

`pg_redis_async.databases` 显式列出允许投递的业务库。launcher 不连接任何数据库，直接扫描共享 `pg_database`，不占用模板库或维护库连接。逐条跳过缺失、模板、不可连接、非法或超额条目；recovery 不启动 sender。资格失败退避 1–60 秒，仅配置 reload/显式 start 重置，普通业务提交和 ACK 不会重置。

## 配置目标

新安装默认暂停，目标默认禁用。名称绑定 endpoint 身份，替换 endpoint 使用新名称。Redis DB 0 可直接使用，无需专门新建逻辑 DB，但业务前缀与 fence 必须隔离。

```sql
SELECT redis_async.add_destination('cache', '{"host":"redis.example.internal",
  "security":{"auth":"none"},"min_pool_size":1,"max_pool_size":4,
  "options":{"max_inflight_batches":4}}');
SELECT redis_async.add_destination('private_cache', jsonb_build_object(
  'host','redis-b.example.internal','db',2,'security',$1::jsonb));
SELECT redis_async.set_destination_security('private_cache', $1::jsonb);
```

每个目标的连接池和认证配置属于当前 PostgreSQL 业务库。后两条例子用客户端参数绑定完整 `security` 对象到 `$1`。`security.auth` 取 `acl` 时同时提供 `username` 和 `password`，取 `password` 时仅提供 `password`，取 `none` 时跳过 Redis AUTH。TLS 默认 `verify_full`。私有 CA 用 `ca_certificate`，mTLS 同时提供 `client_certificate` 与 `client_key`。仅用证书认证的目标选择 `auth: "none"`。明文连接须显式设置 `tls_mode: "disabled"`。

逻辑恢复后默认暂停。使用公共根证书或明文的免 AUTH 目标，在新 fence 就绪后可直接显式启用。使用私有 TLS 材料的免 AUTH 目标保留免认证模式，只需补齐 PEM。密码和 ACL 目标须补录凭据。原地升级时，旧目标两个文件引用均为空即可直接启用；只有 CA 引用时保留免 AUTH、等待补齐 TLS。已有凭据引用的目标须显式提供安全配置。`stats(target)` 的 `limits` 字段显示 `auth_mode`、`requires_tls_material` 和 `security_configured`。

通过绑定参数传递材料，配置连接将 `log_parameter_max_length` 和 `log_parameter_max_length_on_error` 均设为 `0`，并关闭代理和审计工具的参数值记录。逻辑备份排除私表。数据库特权读者可读取材料，数据卷、WAL、副本和物理备份都需加密和访问控制。

池默认 min/max 为 1/1，范围 `0 <= min <= max <= 32` 且 max 至少 1。min 是尽力维持的空闲数，max 包括借出连接；超出 min 的空闲连接 60 秒后回收，每 5 秒检查。每库每目标独立池。补建连接只校验当前 fence，不安装旧 epoch；借用时不增加一次 fence RTT，实际写入 Lua 原子校验。命令能力按连接缓存。

后台补连失败会用认证、fencing 等底层错误码唤醒等待借用的任务，不把这些失败静默改报成池等待超时。

默认每目标一个在途 batch；`max_inflight_batches` 最多提高到 max pool size，不同 batch 的逻辑身份和已编译物理键必须无交集。每批使用一个连接 pipeline 多个独立身份的 Lua 调用，逐条处理回复。TLS、DNS、网络和池维护由独立原生 I/O 线程持续驱动；SPI 只在 sender 的 PG 主线程运行。

### Fencing 与托管 Redis

默认 `strict_persistent` 模式要求预建不带过期时间的 fence：

```sql
SELECT fence_key FROM redis_async.stats('cache');
```

首次启用前，用 Redis 管理连接执行 `SET <fence_key> 00000000000000000000 NX`。维护、重启和恢复时保留此键；旧 writer 仍可能执行时禁止重置。sender 安装 PG 中单调递增的 epoch，并在每个写入 Lua 内校验。连接或 pipeline 响应不确定时作废整池，下一次写入前先提交并安装新 epoch。PG 提升前必须隔离旧主；关闭 TCP 或得到 applied 不是主机隔离。

`set_target_options` 支持以下显式选择：

| 选项 | 语义 |
| --- | --- |
| `eviction_check: "strict"` | 默认；CONFIG GET 必须成功，持久 fence 模式要求 noeviction 或 volatile-* |
| `eviction_check: "best_effort"` | CONFIG 被 ACL 禁止/命令不可用时记录警告；已知不安全的策略在持久 fence 模式仍失败 |
| `eviction_check: "disabled"` | 跳过 CONFIG，操作者负责 fence 持久性 |
| `fence_mode: "auto_bootstrap_cache"` | 显式允许在 fence 缺失时用持久的时间戳/UUID/epoch token 初始化，可用于临时或 allkeys 缓存 |

缓存模式在**整个键空间丢失后对迟到写入的保证较弱**，也无法证明所有旧缓存已重建。曾有 writer/已应用工作的目标实际发生缺 fence bootstrap 时才持久标记 `resync_required`，普通重连不置位。`<fence>:cold` 见证可在安装回复丢失后恢复同一事件；确认处理后保留见证，重新启用不重复告警。池内冷事件计数与持久总数分开。消费者应重建/核对完整投影空间，暂停并确认 quiescent，再调用 `acknowledge_resync(target)`；它只确认处理完成，不代替重建。切换 fence 模式或重设不兼容 token 前，必须暂停、确认封印并隔离 writer。strict -> cache 可接续已封印的旧十进制 token；cache -> strict 需显式持久 reseed。

Redis ACL 随模式和计划变化：按需 AUTH/SELECT、EVAL/EVALSHA/SCRIPT LOAD、fence GET/SET/PTTL、能力检查及展开后的业务命令都要在目标验证。扩展不会自动换服务器或 Redis DB。

## 注册消费者投影

消费者负责业务表、触发器、依赖展开、缓存键和 TTL。投影签名为 `(text,jsonb) -> jsonb`，必须是 **STABLE SECURITY INVOKER**，固定不含 `$user` / `pg_temp` 的 search_path。sender 需要显式表/函数权限和 RLS 策略；每批投影使用新的 **READ ONLY READ COMMITTED** 事务。

```sql
CREATE SCHEMA demo;
CREATE TABLE demo.product(id bigint PRIMARY KEY,name text NOT NULL);
GRANT USAGE ON SCHEMA demo TO redis_async_sender;
GRANT SELECT ON demo.product TO redis_async_sender;
CREATE FUNCTION demo.product_v1(k text,ctx jsonb) RETURNS jsonb
LANGUAGE sql STABLE SET search_path=pg_catalog AS $$
 SELECT CASE WHEN p.id IS NULL THEN
   jsonb_build_object('operations',jsonb_build_array(
     jsonb_build_object('kind','delete','keys',ARRAY['demo:product:'||k])))
 ELSE jsonb_build_object('operations',jsonb_build_array(
   jsonb_build_object('kind','set','key','demo:product:'||k,'value',p.name,
     'expiry',jsonb_build_object('kind','none')))) END
 FROM (SELECT 1) seed LEFT JOIN demo.product p ON p.id=k::bigint
$$;
SELECT redis_async.register_projector('product','v1','demo.product_v1(text,jsonb)');
SELECT redis_async.configure_projector_policy('product',
  ARRAY[session_user]::regrole[],ARRAY['cache'],ARRAY['demo:product:']);
SELECT redis_async.activate_projector('product','v1');
SELECT redis_async.set_enabled('cache',true);
SELECT redis_async.request_worker_start();
-- 在事务外执行；改为当前业务库名并保留其他条目。
ALTER SYSTEM SET pg_redis_async.databases='appdb';
SELECT pg_reload_conf();
```

策略以角色名称保存，准入时解析当前有效角色。`authorization_mode` 默认 session；`set_security_policy('effective','unknown')` 改用外层 SET ROLE 身份。definer wrapper 不会自动让其所有者成为准入主体。应用只授予所需 schema USAGE / API EXECUTE。跨主体读票用 `grant_receipt_reader(role_name)` 显式授权；默认未授权与不存在均返回 unknown，防止序号枚举。显式选择 `receipt_privacy => 'error'` 才返回授权错误。

注册版本应保持不可变。默认 `digest_mode=none` 仍检查函数契约和权限；`set_projector_guard(name,version,'canonical')` 可显式开启函数体、语言、签名/返回值和设置的 canonical 摘要，避免依赖反解析 SQL 的排版。应针对实际 dump/restore 与 PG major 升级路径验证摘要兼容性。

## 选择入队模式

触发器驱动的 dirty cache 收敛优先使用**合并脏键**：

```sql
BEGIN;
UPDATE demo.product SET name='tea' WHERE id=42;
SELECT redis_async.mark_dirty('cache','product','42');
-- 或 mark_dirty_batch('cache','product',ARRAY['42','43'])。
COMMIT;
```

重复修改只维护一行 `(target,projector,logical_key)`，增加 dirty_gen；完成时只删除取出时的那一代，网络执行期间的新提交会继续保留为 dirty。每次修改不产生回执或终态行，存储按不同待办键数量增长。

需要精确屏障时使用**逐票入队**：

```sql
BEGIN;
INSERT INTO demo.product VALUES(42,'tea');
SELECT redis_async.enqueue('cache','product','42');
SELECT redis_async.transaction_receipts(ARRAY['cache']) AS tickets
\gset
COMMIT;
SELECT (redis_async.wait_synced(:'tickets'::redis_async.receipt[],2000)).*;
```

在 DML 事务最后收集实际回执，savepoint 回滚会移除相应行和票。提交后可换同一业务库、同一授权主体的池连接等待，也可显式授权其他读票角色。多目标分别取得回执；seq 分配不是提交顺序，不能用 max(seq) 或范围当屏障。

applied 表示 PG 已确认某次 fenced Redis 操作成功，或投影明确返回了本地 noop。timeout 后工作仍可继续，terminal 包含 dead、retired 和 unknown，需要逐票检查。过期或未授权的证明返回 unknown。等待端登记整组精确票，回执状态提交后唤醒匹配的等待者。整分区过期时可按目标唤醒。等待要求 READ COMMITTED，最大 30 秒，每库最多 64 个等待者。每事务最多收集 65,536 项内部修改或票。有存活扩展修改时禁止 PREPARE。

请在 READ COMMITTED 下退休目标和卸载扩展。扩展在排除并发准入后读取最新已提交的逐票及 dirty 工作，再决定能否退休或卸载。

至少一次投递意味着丢回复或 PG 确认失败后重新读取最新已提交状态、退避并重试。Redis 成功不证明 AOF/副本持久化或当前缓存内容。旧 revision 的 dead 不再阻塞新 revision；`replay_dead_letter` 只重放当前激活 revision，过期版本死信保留供显式退休。

## 计划格式与资源限制

计划含 operations，唯一空计划是 `{"operations":[],"noop":true}`。键必须符合入队时捕获的前缀，不能触碰 `__pg_redis_async:`。noop 默认可本地完成，`noop_verify_fence: true` 改为要求 Redis 校验。

| kind | 字段 |
| --- | --- |
| set | key、字符串 value、明确 expiry |
| json_set | key、JSON value、expiry，可选 path，默认 `$` |
| json_del | key，可选 path，默认 `$` |
| delete / unlink | 非空 keys 数组 |
| hset / hdel | key、fields 对象 / 非空字段数组 |
| sadd / srem / zrem | key、非空 members 数组 |
| zadd | key、成员到有限 score 的 members 对象 |
| script | 已注册 name、version、keys、args |

expiry 为 `{"kind":"none"}`、`{"kind":"relative","ms":...}` 或 `{"kind":"absolute","unix_ms":...}`。相对 SET 使用 PX，绝对过期使用同一 Lua 组内的 SET + PEXPIREAT，避免隐含 Redis 6.2 PXAT 门槛。另支持 `{"kind":"keep"}` 保留 TTL（SET KEEPTTL 需服务器支持）与 `{"kind":"persist"}` 显式移除 TTL。JSON 子路径更新的 none/keep 保留外层键 TTL；根 JSON 的 none 移除 TTL。相对 TTL 在重试时重新计算。可选计划级 `min_version: {"key":"demo:version:42","value":"123"}` 规范化新旧两侧的前导零后原子比较非负十进制版本串，旧计划跳过；版本键也校验前缀并参与并发物理键隔离。消费者应独占版本键，并使版本真实反映源状态的新旧。

脚本只允许受限模板，不运行任意 Lua：SET、DEL、UNLINK、PERSIST、PEXPIREAT、PEXPIRE、HSET、HDEL，KEYS/ARGV 下标 1–99，最多 64 行。用 `register_script` 注册，在投影中放行 name@version。编译结果使用扁平 RESP 参数和去重 KEYS。pipeline 减少 RTT，各身份仍是独立的 Lua 原子组；**原子执行不等于出错回滚**，部分写入必须能由幂等重试修复。

默认每批从 512 行窗口选 32 身份/128 行，合计 1 MiB wire 预算；每计划 128 操作/512 展开命令、每命令 512 参数、256 KiB 投影、1,024 字节 logical key，入队 batch/等待最多 1,024 张票。目标选项可调 batch_rows、batch_keys、connect_timeout_ms（2,000）、command_timeout_ms（2,000）、projection_timeout_ms（100）、max_event_attempts（10）。

sender 在每个身份开始前检查投影批的软预算。单目标就绪时预算为 500 ms，至少两个目标已启用且未处于网络退避时为 16 ms。已经开始的投影受自身超时约束，延后的身份保留原尝试次数。sender 在目标轮次之间处理已返回的 Redis 回复。多目标就绪时，超预算目标等候本批实际投影时长后再投影，等候上限 250 ms。确定性事件错误达到尝试上限后进入 dead，基础设施、ACL 和未知代理错误触发目标退避。

## 容量、retention 与运维

共享原子计数器负责预留容量，首次使用作用域或重启后，在短暂初始化屏障内从已提交活跃行和事务性终态计数重建，函数返回前释放屏障；新目标配置时初始化，顶层或 savepoint 回滚会回收其临时 scope，不把队列表写锁持有到业务提交。固定快照事务首次使用前需在 READ COMMITTED 初始化。普通写入不持有 budget 行锁到 COMMIT；事务/savepoint 回滚归还预留，删除/ACK 释放的容量提交后才供其他事务复用。准入复核使用本次 CAS 成功时的值，不让其他事务的私有 credits 误拒已有预留。管理员先串行读取再合并部分限额，避免并发配置互相覆盖；限额降低与 CAS 准入双向复核，普通入队不取配置行锁。目标预留失败立即撤销库级预留。默认每目标 65,536、全库 262,144 活跃行，每行估算字节预算 1,536，终态预留数为活跃限额的四倍；`terminal_bytes` 至少 256，对应一条终态的估算空间。逐票模式按写入率×保留期规划容量；dirty 模式没有逐次终态增长。

```sql
SELECT redis_async.configure_limits(
  '{"active_rows":100000,"active_bytes":153600000,"terminal_rows":2000000,"terminal_bytes":512000000}',
  'cache');
SELECT redis_async.set_retention('2 hours','7 days');
SELECT redis_async.set_overflow_policy('cache','evict_oldest_applied','1 minute');
```

target 省略/NULL 表示数据库级策略。目标没有 `quota_policy` 行时继承库级 overflow 与 `minimum_retention`；未配置库级或目标级 floor 时默认为 1 分钟。已有显式目标行在仅目标受限时优先，包括 backpressure。`configure_limits` 创建行时复制当时的有效 overflow 和 floor，后续库级变更不覆盖它。升级会保留显式目标策略，调整库级默认值时应一并检查目标配置。

backpressure 抛 53000。evict_oldest_applied 仅在终态容量不足、活跃行/字节均可满足且**全部失败作用域**都允许淘汰时，删除过最短保留 floor 的成功证明；任一失败作用域选择 backpressure 或 fail-open 都不能被另一方的淘汰策略绕过。优先清理当前目标；只有目标容量已满足、库级终态容量仍不足且库级显式开启淘汰，才跨目标回收。两步共用 64–1,000 行有界预算，每行遵守库级与所属目标的 floor。重试仍无法入队时，通过子事务回滚本次试探性淘汰、删除账本和清理计数，再决定失败或省略。后台在 90% 终态容量水位主动清理，库级扫描也包含已退休目标的合格证明。

仅仍然受限的作用域决定结果：**所有受限作用域**均允许 fail_open_resync 才省略新工作；任一受限作用域选择 backpressure 或淘汰后仍不足，语句就抛 53000。fail_open_resync 单独持久记录每目标最多一行的重建请求，观测合并为 resync_required，省略新工作而不回滚业务。此时 enqueue_batch 返回**空数组**，enqueue 返回 NULL，dirty 模式可省略新出现的不同键；已有义务仍保留。消费者必须监控并重建，不可把遗漏理解为 applied。

applied/retired 默认保留 24 小时/7 天，支持正、有限且不含日历年月的时长。缩短影响现有终态，延长只影响仍保留的证明。终态按 UTC 日分区。清理从每批 1,000 行开始，可增至 10,000 行，共享 50 ms 软预算。两种状态各分一半额度，最早到期的优先。一次清理删除至少半个初始批量时，约 25 ms 后可再次清理，通常间隔为 1 秒。

日计数由语句 transition table 聚合，完整过期分区在独立 NOWAIT 维护事务中利用日计数 DROP。读写忙时推迟 DDL，行级清理继续。今日/次日分区通过独立建表和 ATTACH 预建，ACK 对分区与 INSERT 使用同一个时间戳。插入与删除分别记账，删除项复用 PostgreSQL 固定进程槽，汇总净计数用于重建和整区回收；未提交的业务淘汰不锁住同目标 ACK 使用的插入计数行。两份账本随过期分区移除，不参与逻辑配置 dump。pending/retry/dead 不会因年龄自动删除。`clean_batch_size` / `clean_budget_ms` 支持 reload。逻辑预算不涵盖 WAL、索引、bloat、临时文件和文件系统空间。

- 暂停：set_enabled(target,false) 或 set_database_delivery(false)，提交后 wait_quiescent(token)。旧 writer 不可联系时可能无法完成屏障；已安全暂停的目标在调整池/凭据后仍保持 sealed。没有未隔离 writer 时，离线 stop 可在 SQL 内封印，无需运行 worker。
- 停启：request_worker_stop / wait_worker_stopped，然后按需移出 allowlist；显式 request_worker_start 才恢复 stopped 投递。超额库调度为实际 dirty/探测工作平滑排空并轮转，不每 5 秒强杀。
- 修复：stats、dead_letter、管理员专用 dead_letter_detail / dirty_dead_letter 提供诊断。修复后 replay_dead_letter；明确放弃用 retire_receipts(tickets,reason) 或 retire_dirty(target,reason)，必须先确认暂停。retire_target 要求没有未完成工作。
- 观测：stats(target).limits 包含池配置、采样的实时连接数、投影/Redis 延迟、累计 applied/coalesced/batches/reconnects/clean/config_errors，以及互斥的入队到 ACK 延迟桶；不是精确提交时间延迟。database_stats 提供 worker 时间、SPI abort、容量和 retention。cleanup/SPI abort 计数针对当前 postmaster 生命周期，其他持久累计计数跨重启。quota.ready 标识是否已重建，usage 包括开放事务的容量预留。池指标约每秒采样；池内冷缓存/淘汰警告针对当前池，另有持久冷事件总数；普通重连不置 resync_required。曾写入目标实际缺 fence bootstrap，或 fail-open 溢出时才请求重建。bootstrap 见证可在丢回复后恢复，acknowledge_resync 保留已确认见证，重新启用不重复告警。pg_monitor 只有脱敏聚合，不暴露集群 allowlist、凭据或原始逻辑键。
- 恢复升级：逻辑 dump 只携带配置，不携带队列、dirty、回执、runtime、身份或启用意图；恢复后显式回填并启用。SQL 用 ABI 判断兼容性。升级前检查全部注册投影的固定 search_path；未固定时明确拒绝，并提示 ALTER FUNCTION ... SET search_path。增量 UPDATE 可在暂停、封印、停止/移除 sender 并取得独占所有权后保留 pending/dead 工作；替换已加载动态库仍需停止 PG。DROP 要求工作清空且 sender 已封印停止。提升前隔离旧主。

## 开发

```sh
cargo install cargo-pgrx --version 0.20.1 --locked
cargo pgrx init --pg18 "$(command -v pg_config)"
cargo pgrx package --no-default-features --features pg18 --pg-config "$(command -v pg_config)" --out-dir target/package --cargo=--locked
cargo test --no-default-features --features pg18 --test native
uv run --script tests/integration.py --package target/package --sql-only
uv run --script tests/integration.py --package target/package --redis-image redis:8.12.0-alpine
uv run --script tests/integration.py --package target/package --benchmark-case B01 --benchmark-seconds 60 --benchmark-output /tmp/pgra-b01.json
```

pg15–pg19 只选择一个 Cargo feature。测试程序复制 PG 到私有安装，以 prove/psql 运行 pgTAP，再启动两个独立的一次性 Redis 和故障代理。Docker、OpenSSL、Perl、pgTAP 和 uv 用于测试。Linux DNS 切换通过 libnss-wrapper 作用于一次性 PG 的进程环境。`--redis-image-b` 选择 B 的服务器版本，`--upgrade-from` 增加旧包离线升级场景。[验收要求](docs/acceptance.md)和[设计评审](docs/design-review-spec.md)定义用例与性能预算，每次修订的执行结果保存在 CI 产物中。

[Actions](.github/workflows/ci.yml) 定义十个 PG/架构组合的构建测试。package.sh 生成 DEB、归档、manifest 与校验和；tag 发布使用同一包布局并要求版本与 Cargo 一致。不跨 PG major/CPU 架构复用动态库。Homebrew LLVM 构建可能需要 CLANG_NO_DEFAULT_CONFIG、SDKROOT、LIBCLANG_PATH。

## 许可证

[MIT](LICENSE)。
