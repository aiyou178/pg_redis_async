# 操作与故障语义 · pg_redis_async 0.0.2（未发布）

在 PostgreSQL 15–19 的业务事务里记录刷新义务，由原生后台进程按目标投递 Redis。每张 `(target, seq)` 票独立确认；`seq` 不是提交顺序。网络故障不会拖住业务提交，但本地队列配额用尽会让入队事务失败。接口和故障模型见[设计规格](design/pg_redis_async.md)。

## 构建与安装

使用 Rust ≥1.99.1、PostgreSQL **15.10+ / 16.6+ / 17.2+ / 18.7+ / 19.x**、`pgrx`/`cargo-pgrx` **0.20.1**、libclang 和对应 major 的服务端开发头文件。运行不依赖其他 PG 扩展，SQL 测试使用 pgTAP。Redis 版本兼容范围随 redis-rs 客户端，扩展不硬编码最低版本；仅配置独立可写 endpoint，不做 Cluster/Sentinel 拓扑发现。使用者核对实际 server 的命令、模块及 ACL，使用 JSON 的投影才要求 `JSON.SET`。8.12.0 是验收版本，不是下限。每个 PG major / CPU 架构分别构建，不能混用动态库。以下以 PG18 为例：

```sh
cargo install cargo-pgrx --version 0.20.1 --locked
cargo pgrx init --pg18 "$(command -v pg_config)"
cargo pgrx package --no-default-features --features pg18 --pg-config "$(command -v pg_config)" --out-dir target/package --cargo=--locked
```

将包中的库和 extension 文件安装到该 PG 配置对应目录，保留现有 `shared_preload_libraries` 并加入 `pg_redis_async`，重启 PG。launcher 使用维护库 `postgres`，只向 `pg_redis_async.databases`（逗号分隔、最多 64 个非模板库名，默认空）派生 sender。`pg_redis_async.max_workers` 默认 4；为 launcher 再留一个 `max_worker_processes` slot。修改 allowlist 或 slot 配额后 reload。部署自己的凭据文件，配置 `pg_redis_async.credentials_file` 为绝对路径。不需要单独建立投递数据库；直接在现有业务库安装，outbox 与业务 DML 同库提交。`postgres` 只是现有维护库，不存业务队列。先一次性创建 `CREATE ROLE redis_async_sender NOLOGIN;`，然后在每个选定数据库 `CREATE EXTENSION pg_redis_async;`。不把此角色授予应用；它需要该库 CONNECT，以及投影函数 EXECUTE、业务 schema USAGE 和相关表的最小 SELECT。不要让它继承特权、业务表所有权或绕过 RLS。

## 第一次启用

1. 使用 `redis_async.configure_target` 配置明确的 host、port、DB 和安全引用；默认 TLS `verify_full`，默认 CA 为公开根，私有 CA 通过 `ca_ref`。只有显式 `tls_mode=>'disabled'` 才用明文 TCP。每库最多 16 个未退休目标。`credentials_ref IS NULL` 明确表示无 AUTH。凭据 JSON 形如 `{"credentials":{"west":{"username":"writer","password":"…"}},"cas":{"internal":"-----BEGIN CERTIFICATE-----\n…"}}`，必须是 PG OS 用户拥有的普通文件、权限 `0600`，不跟随末级符号链接。原子替换文件后调用 `reload_credentials()`；只轮换所引用材料确实变化的目标。
2. **在全新且独占的目标键空间上**，管理员读取 `SELECT fence_key FROM redis_async.stats('west')`；在指定 Redis DB 用 `SET <fence_key> 00000000000000000000 NX` 初始化一次（20 个零，无 TTL）。运行时永不创建缺失的 fence。使用 `noeviction` 或 `volatile-*`。业务 ACL 不能接触 `__pg_redis_async:*`；sender ACL 限制到本目标保留键与业务前缀，按使用情况授予 AUTH、SELECT、CONFIG GET（只读取逐出策略）、COMMAND INFO、SCRIPT LOAD、EVAL/EVALSHA 和脚本实际用到的命令。禁止其他写入者触及该 fence。丢失键、回退 Redis 快照、PITR 或服务更换时，**先隔离所有旧会话**，用新目标身份和全量回填恢复；不能简单把旧键重置为零。
3. 注册 `STABLE SECURITY INVOKER (text,jsonb) RETURNS jsonb` 函数，设置 `allowed_roles/allowed_targets/key_prefixes`，再激活版本。注册时记录函数定义摘要，执行时重新检查；每次投影读取当时已提交的源。授权应用 `USAGE ON SCHEMA redis_async` 及需要的 `enqueue`、`enqueue_batch`、`transaction_receipts`、`receipt_status`、`wait_synced` 函数的 EXECUTE。按 `session_user` 记票；可另建 `redis_async_reader` 角色并授予跨主体读票权限。`pg_monitor` 只能通过 `stats()` 查看聚合。配置、注册和管理接口默认仅安装者可用。
4. 设置各自的 `set_enabled(target,true)`、`request_worker_start()`（新库默认 paused），将库加入 allowlist 并 reload。此后 crash/restart、失去唤醒和目标恢复均无需下一笔业务写入。业务端按[双目标示例](design/pg_redis_async.md#8-消费者接入与双目标时序示例)入队，在最后一次 DML 后收集票，只在 COMMIT 成功后、同库同主体的连接上等待。`applied` 是 Redis 成功回复并在 PG 提交的历史证据，不含副本/AOF 持久化证明。

## 操作格式与资源上限

`set` 和 `json_set` 接受 `key,value,expiry`，`set.value` 为字符串，`json_set.value` 为 JSON 值；`expiry` 为 `{"kind":"none"}`、`{"kind":"absolute","unix_ms":...}` 或 `{"kind":"relative","ms":...}`。`delete` 接受非空 `keys`。`{"operations":[],"noop":true}` 是唯一空计划。每张票的计划在一次检查 fence 的 Lua 调用内执行；Redis 运行时错误可能保留先前操作，重试必须能修复。网络回复不明时重新连接、取得更大的 epoch、重新投影。定序按数据库持久化 `bigint` epoch；Lua 用等宽十进制比较，连**迟到的安装请求**也不能倒退。SQL 的投影、发送及确认分别在不同阶段，网络 I/O 不占用 PG 事务。

`register_script` 接受受限模板：每行 `redis.call('SET', KEYS[1], ARGV[1])`、`DEL/PERSIST`（一个 KEYS 参数）或 `PEXPIREAT`（一个 KEYS、一个 ARGV）。下标 1–99，最多 64 行；不执行任意上传的 Lua。投影以 `allowed_scripts => ARRAY['name@version']` 声明，再返回 `{"kind":"script","name":"name","version":"v1","keys":["demo:42"],"args":["new value"]}`。注册版本和入队时的前缀快照共同限制键范围。`required_capabilities` 是需要通过 Redis `COMMAND INFO` 检查的命令名。

每次取最多 128 张到期票，只合并同一目标、投影、激活代、授权快照及逻辑键；其余身份随后轮转。同键旧版本含死信时，新版等待旧票重放/退休。每轮每目标最多一个请求；每票最多 128 项、512 条展开命令、256 KiB 投影、1 MiB 请求，逻辑键最多 1024 字节；batch 入队及单次等待均最多 1024 票，等待上限 30 秒。投影 deadline 100 ms，连接及命令各 2 秒；确定的事件错误 10 次进入死信，网络及响应不确定只触发目标退避。独立身份失败不会作为整批成功。

`configure_limits('{"active_rows":...,"active_bytes":...,"terminal_rows":...,"terminal_bytes":...}', target)`；省略 target 为全库。行和估算字节分 16 桶，每票接纳时预留终态空间 256 字节；锁竞争或碎片可导致保守的 `53000`，客户端须重试整个业务事务。默认 active 目标 65,536 行、库 262,144 行，字节各为行预算 ×1536，terminal 行预算为 active 的 4 倍。留出 WAL、索引、autovacuum 与磁盘空间。applied/retired 的默认保留窗口为 24/168 小时，可配置，见下节；清理后为 `unknown/not_found`。不会定期删除待办或死信。

## 连接池与保留期配置

```sql
SELECT current_database(); -- 当前业务库，非单独投递库
SELECT redis_async.set_target_pool('west', min_pool_size => 1, max_pool_size => 4);
SELECT limits->'pool' FROM redis_async.stats('west');
SELECT redis_async.set_retention(applied => interval '48 hours', retired => interval '14 days');
SELECT redis_async.database_stats()->'retention';
```

以上为未发布 0.0.2 的管理员接口。池默认 1/1，min 为尽力维持的空闲连接数，max 包含借出连接，范围 `0 <= min <= max <= 32` 且 max≥1。min=0 仍需先完成 fenced 握手。超出 min 的空闲连接 60 秒后回收、每 5 秒检查；checkout/校验/执行总截止 2 秒。每目标仍至多一个在途 batch；加大 max 不保证吞吐提升。更改池配置在提交后递增目标 generation 并关闭旧池，未确认工作重新投影；相同配置不轮换。凭据变更或响应不确定也销毁受影响的整池。池内补连共用 epoch，仅校验已有 fence，不再次安装旧 epoch；暂停仍须等待独立 quiescent 屏障。连接池实际配置和网络预算应计入每库最多 16×32 socket 的上限。

保留期默认 applied 24 小时、retired 7 天，自 terminal_at 起算，正且有限，不含日历年/月；天规范为固定 24 小时。事务/savepoint 回滚恢复旧配置，显式策略随逻辑 dump/restore。缩短立即作用于已有终态时间，使旧证明在下一次有界清理可过期；延长不恢复已删证明。每轮每种终态最多 100 行，sender 暂停/停止可延后清理，所以不是准确删除期限；pending/retry/dead 不因 retention 过期。Redis 可使用既有 DB 0，专用 DB 可选，必须隔离键前缀和 fence。

0.0.1→0.0.2 必须按下方 stop/fence/移出 allowlist 后离线替换库并重启，再于各使用库 `ALTER EXTENSION pg_redis_async UPDATE TO '0.0.2';`。核对后恢复 allowlist 并显式启动；旧目标获得池默认 1/1，原回执/策略/配额保留，不能在线覆盖已加载库。所有共享库的数据库升级后才恢复投递。

## 停止、恢复与验收

`set_enabled('west',false)` 返回暂停代号，提交后 `wait_quiescent(token)` 用新 fence 确认旧写入已失效；无法联系目标只能返回 timeout。处理 dead 用 `replay_dead_letter`；明确放弃必须先暂停并完成 fence，再 `retire_receipts`，其审计原因是简短代码。目标不可原地更换服务，退休名不可复用。`request_worker_stop()` + 提交后 `wait_worker_stopped()` 持久停机；再移出 allowlist、reload，才能卸载/离线升级。备库提升前**先隔离旧主到 Redis 的写路径**。逻辑恢复只还原配置，生成新实例身份，保持 paused，无旧票或自动投递；核对授权、容量、端点和 fence 后重新回填。

真实验收使用临时 `initdb`、独占 Unix socket、两个不同 Redis 容器和可控 RESP 代理。需要本机 PG 18 工具、Docker、OpenSSL 和 `uv`；只创建临时服务，不使用现有数据库。可用 `--redis-image` 指定同版本的本地镜像。

```sh
uv run --script tests/integration.py --package target/package --redis-image redis:8.12.0-alpine
```

本机 release 构建的测试环境、逐项结果和未测分支见[验收记录](verification.md)。`stats()` 默认返回最多 16 个在用目标；传入明确名称也可查退休目标。`database_stats()` 从全库配额桶和共享内存返回计数、预算、worker 启动时间、最近 sweep 及派生耗时，可供 `pg_monitor` 抓取。等待使用单调时钟，系统校时不会延长等待期限。

在使用 Homebrew LLVM 的 macOS 构建机上，如 pgrx 拒绝 Clang 自动加载默认配置，先设置 `CLANG_NO_DEFAULT_CONFIG=1`、`SDKROOT="$(xcrun --show-sdk-path)"`，并将 `LIBCLANG_PATH` 指向对应 LLVM 的 `lib` 目录。Linux CI 在 amd64/arm64 各自构建；跨机构建时使用 `cargo pgrx package --bundle <目标平台 bundle>`，不能把本机动态库复制到另一架构。
