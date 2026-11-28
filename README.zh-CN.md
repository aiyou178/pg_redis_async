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
| PostgreSQL | **15.10+、16.6+、17.2+、18.7+ 或 19.x**；构建和运行的 major 必须匹配 |
| Rust / pgrx | 源码构建使用 **1.99.1 / 0.20.1** |
| Redis | 版本范围随 redis-rs 客户端；配置独立可写 endpoint |
| 其他 PG 扩展 | 无 |

扩展不硬编码 Redis 最低版本，版本兼容范围随 [redis-rs](https://docs.rs/redis/1.8.0/redis/)。使用者须自行核对实际目标支持所需命令、模块和 ACL；`JSON.SET` 仅在使用它的计划中必需。**8.12.0** 是测试镜像示例，不是版本下限；当前不做 Cluster/Sentinel 拓扑发现。PostgreSQL 最低小版本同时约束构建和实际运行的服务。

### 服务端软件包

[发布流程](.github/workflows/release-packages.yml) 在 Ubuntu 24.04 上分别构建 **PostgreSQL 15–19 × Linux amd64/arm64** 的 DEB 和二进制压缩包，要求 glibc 2.39+。可在 [GitHub Releases](https://github.com/aiyou178/pg_redis_async/releases) 下载匹配 PostgreSQL major 和 CPU 架构的包。下面以已下载的 PG18/amd64 包为例。

```sh
PGRA_PACKAGE_VERSION='<已下载包的版本号>'
sha256sum -c "pg_redis_async-${PGRA_PACKAGE_VERSION}-pg18-linux-amd64.SHA256SUMS"
sudo apt install "./postgresql-18-pg-redis-async_${PGRA_PACKAGE_VERSION}_amd64.deb"
```

也可解压二进制包，在其目录执行 `sudo ./install.sh /path/to/pg_config`。安装器需要 Python 3，核对目标 PostgreSQL major、minor 基线和 CPU 架构后，再复制库和 SQL 文件。包附构建信息与校验和。其他兼容环境可从源码构建。

### 在 PostgreSQL 中启用

保留现有配置，把 `pg_redis_async` 加入 `shared_preload_libraries` 并重启。每集群先创建一次受限 sender 角色，然后连接**现有业务数据库**直接创建扩展。无需单独建投递库；outbox 与业务表必须同库，才能随业务 DML 原子提交：

```sql
CREATE ROLE redis_async_sender NOLOGIN;
SELECT current_database(); -- 当前业务数据库
CREATE EXTENSION pg_redis_async;
SELECT extversion FROM pg_extension WHERE extname = 'pg_redis_async';
```

扩展名是 `pg_redis_async`，它在**当前业务数据库内**使用的专用 schema 名是 `redis_async`。以已有业务库 `appdb` 为例：

| 层级 / 对象 | 示例 | 用途 |
| --- | --- | --- |
| 当前业务数据库 | `appdb` | 同时保存消费者源表与本库的扩展状态 |
| 消费者业务表 | `demo.product` | 保留在消费者自己的 schema 中 |
| 扩展 schema | `redis_async` | `appdb` 内用于扩展管理表和 SQL 函数的命名空间 |
| logged outbox 表 | `redis_async.outbox_active` | 保存 pending、retry、dead 投递工作 |
| 终态回执表 | `redis_async.receipt_terminal` | 保存 applied、retired 回执，按 retention 清理 |

业务 DML 与 `redis_async.enqueue()` 在同一事务中执行，业务变更和 outbox 插入一起提交或回滚；表位于不同 schema 不影响事务原子性。提交后，sender 连接这个业务库读取 outbox，成功投递的确认在后续 worker 事务中提交。应用通过扩展函数操作，不直接读写内部表。每个安装扩展的数据库各自拥有 `redis_async` schema 和 outbox；即使换池连接等待回执，也必须连接原业务库。

launcher 仅使用现有维护库 `postgres` 发现目标库，不在那里存储投递工作；只向 allowlist 中的非模板业务库派生 sender。新库默认 paused，新目标默认 disabled。

| 设置 | 默认值与含义 |
| --- | --- |
| `pg_redis_async.databases` | 空；显式数据库名用逗号分隔，最多 64 个 |
| `pg_redis_async.max_workers` | 4 个数据库 sender，launcher 另占一个 PG worker slot |
| `pg_redis_async.credentials_file` | 受保护 JSON 凭据/CA 文件的绝对路径 |

这些设置支持 reload；首次加载库需要重启。sender 角色只授予数据库 CONNECT、业务 schema USAGE、投影 EXECUTE 和所需表 SELECT。保持 NOLOGIN，不授予超级用户、RLS bypass 或继承特权角色。

## 使用

### 配置明确的 Redis 目标

由扩展管理员创建绑定固定 endpoint 的目标，每库最多 16 个未退休目标：

```sql
SELECT redis_async.configure_target(
  name => 'cache', redis_host => 'redis.example.invalid',
  tls_mode => 'verify_full', ca_ref => 'internal_ca',
  credentials_ref => 'cache_writer');
SELECT redis_async.set_target_pool('cache', min_pool_size => 1, max_pool_size => 4);
SELECT fence_key FROM redis_async.stats('cache');
```

凭据文件必须由 PostgreSQL OS 用户拥有，为权限 `0600` 的普通文件，不跟随末级符号链接。事件里只有引用名：

```json
{
  "credentials": {"cache_writer": {"username": "writer", "password": "replace-me"}},
  "cas": {"internal_ca": "-----BEGIN CERTIFICATE-----\n...\n-----END CERTIFICATE-----"}
}
```

省略 `ca_ref` 时使用公共根证书。`credentials_ref => NULL` 明确表示无 AUTH；明文 TCP 必须显式设为 `tls_mode => 'disabled'`。连接失败不会回退到匿名认证、关闭 TLS 校验或其他目标。

**仅在全新、已隔离的键空间初始化返回的 fence key。** 在指定 Redis DB 用 `SET <key> 00000000000000000000 NX` 写入 20 个零，不设 TTL。使用 `noeviction` 或 `volatile-*`，保护 `__pg_redis_async:*` 不被其他写入者修改，sender ACL 只覆盖自己的保留键和业务前缀。键丢失或 Redis 回档时，先隔离旧会话，再用新目标身份重建，不直接将旧 fence 重置为零。按连接、fence 和计划的实际需要授予命令：配置认证时的 `AUTH`、`SELECT`、读取逐出策略的 `CONFIG GET`、检查能力的 `COMMAND INFO`、`SCRIPT LOAD`、`EVAL` / `EVALSHA`，以及脚本内部调用的命令（fence 包含 `GET` / `PTTL`）。键权限只覆盖返回的 fence 和业务前缀，应用写入者不能修改 fence；使用模块时还需核对该服务器上的模块命令及其 ACL。

`set_target_pool(target, min_pool_size, max_pool_size)` 为每库 sender 的每个目标配置真实连接池，默认 **1/1**，范围 `0 <= min <= max <= 32` 且 `max >= 1`。min 是尽力维持的空闲连接数，max 包含借出连接。即使 min=0，活跃目标仍先做一次 fenced 握手。超出 min 的空闲连接 60 秒后可回收，每 5 秒检查；借用、校验及执行共用 2 秒截止时间。目标不可达时无法保证 min。池大小不改变每目标最多一个在途 batch，增大 max 不承诺吞吐提升。

不同配置提交后关闭旧池并建立新 epoch；未确认工作重新投影重试，相同配置不轮换。凭据/安全轮换或响应不确定会丢弃受影响的整池。补建连接共用当前 epoch，只校验已有 fence，不能重新安装旧屏障。`stats(target).limits->'pool'` 可查配置。不跨目标或 Redis DB 共享连接。Redis 也可直接使用 DB 0，无需单独建逻辑 DB，但仍须隔离业务前缀和 fence。

### 注册读取当前状态的投影

示例将当前管理员登录身份加入入队策略；应用应单独配置策略和最小 SQL 授权。

```sql
CREATE SCHEMA demo;
CREATE TABLE demo.product (id bigint PRIMARY KEY, name text NOT NULL);
GRANT USAGE ON SCHEMA demo TO redis_async_sender;
GRANT SELECT ON demo.product TO redis_async_sender;

CREATE FUNCTION demo.product_v1(logical_key text, context jsonb)
RETURNS jsonb LANGUAGE sql STABLE
SET search_path = pg_catalog
AS $$
  SELECT jsonb_build_object('operations', jsonb_build_array(COALESCE(
    (SELECT jsonb_build_object(
       'kind', 'set', 'key', 'demo:product:' || p.id,
       'value', jsonb_build_object('name', p.name)::text,
       'expiry', jsonb_build_object('kind', 'none'))
     FROM demo.product p WHERE p.id = logical_key::bigint),
    jsonb_build_object('kind', 'delete',
      'keys', jsonb_build_array('demo:product:' || logical_key))
  )));
$$;

SELECT redis_async.register_projector('product', 'v1',
  'demo.product_v1(text,jsonb)'::regprocedure);
SELECT redis_async.configure_projector_policy('product',
  ARRAY[session_user]::regrole[], ARRAY['cache'], ARRAY['demo:product:']);
SELECT redis_async.activate_projector('product', 'v1');
```

sender 以受限身份执行投影，每次尝试读取新的已提交快照。注册的函数定义与版本固定；计划支持有界的 `set`、`json_set`、`delete` 和可重试脚本模板。具体 JSON、TTL 和限制见下方[计划格式与资源限制](#计划格式与资源限制)。应用登录只授予 `USAGE ON SCHEMA redis_async` 和所需 `enqueue`、`enqueue_batch`、`transaction_receipts`、`receipt_status`、`wait_synced` 的 EXECUTE，策略显式放行角色、目标和前缀；配置与管理仍限扩展所有者。跨登录读票可由管理员另建并授予 `redis_async_reader` 角色，普通应用只能查自己的票。

fence 初始化后，启用目标、启动库投递，并更新 allowlist：

```sql
SELECT redis_async.set_enabled('cache', true);
SELECT redis_async.request_worker_start();
-- 改为当前业务库名，并保留 allowlist 的其他库名。
-- appdb 只是示例，ALTER SYSTEM 要在事务外执行。
ALTER SYSTEM SET pg_redis_async.databases = 'appdb';
SELECT pg_reload_conf();
```

### 入队与提交后等待

在 `psql` 中，最后一次相关 DML 后收集实际回执：

```sql
BEGIN;
INSERT INTO demo.product VALUES (42, 'tea');
SELECT redis_async.enqueue('cache', 'product', '42');
SELECT redis_async.transaction_receipts(ARRAY['cache']) AS tickets
\gset
COMMIT;

SELECT (redis_async.wait_synced(:'tickets'::redis_async.receipt[], 2000)).*;
```

等待可换到同数据库、同 `session_user` 的池连接，或显式授予跨主体读票权限的连接。多目标需要传入全部精确回执。序号分配不是提交顺序，`max(seq)` 和序号范围不能作为屏障。

| 结果 | 含义 |
| --- | --- |
| `applied` | 全部目标收到 Redis 成功回复，且 PG 已提交确认 |
| `timeout` | 仍有 pending，已提交业务不会撤销 |
| `terminal` | 至少一票为 dead、retired 或 unknown，逐项查看原因 |

`applied` 是历史证据，不证明 Redis 当前还持有值或 AOF/副本已经持久化。投影必须可幂等重试。Lua 执行可防穿插，但运行错误仍可能留下部分写入；丢回复时重新投影重试。

### 计划格式与资源限制

投影返回 `operations` 数组，键必须匹配入队时捕获的策略前缀；所需命令和脚本版本须在注册投影时声明。唯一合法空计划是 `{"operations":[],"noop":true}`。

| 操作 | 必填字段 |
| --- | --- |
| `set` | `key`、字符串 `value`、`expiry` |
| `json_set` | `key`、JSON `value`、`expiry`；替换 JSON 根，需要目标提供 `JSON.SET` |
| `delete` | 非空 `keys` 数组 |
| `script` | 已注册的 `name`、`version`、`keys`、`args`；投影放行 `name@version` |

`expiry` 必须明确为 `{"kind":"none"}`、`{"kind":"absolute","unix_ms":...}` 或 `{"kind":"relative","ms":...}`。绝对期限已过时删除键；相对 TTL 会在重试时重新计算、可能延长有效期，仅在业务允许时使用。

```json
{"operations":[{"kind":"set","key":"demo:42","value":"tea","expiry":{"kind":"none"}},{"kind":"delete","keys":["demo:obsolete"]}]}
```

`register_script` 仅接受受限模板，不执行任意上传的 Lua：最多 64 行 `redis.call('SET', KEYS[n], ARGV[n])`，或一个 `KEYS` 参数的 `DEL` / `PERSIST`，或一个 `KEYS`、一个 `ARGV` 参数的 `PEXPIREAT`；下标 1–99。例如：

```sql
SELECT redis_async.register_script('replace', 'v1',
  $script$redis.call('SET', KEYS[1], ARGV[1])$script$, ARRAY['demo:']);
```

注册投影版本时声明 `allowed_scripts => ARRAY['replace@v1']`，计划再返回引用 `replace` / `v1` 的 `script` 操作。`required_capabilities` 是执行前用 `COMMAND INFO` 检查的命令名。每张票的完整计划在一次检查 fence 的 Lua 调用内执行；运行错误可能留下前面的写入，重试必须可修复。SQL 投影、网络发送、PG 确认分阶段进行，网络 I/O 不占用 PG 事务。

| 资源 | 限制 / 默认值 |
| --- | --- |
| 同一身份每批吸收到期票 | 最多 128 张；目标、投影版本、激活代、策略和逻辑键须匹配 |
| 每目标调度 | 最多一个在途 batch，其他身份和目标轮转 |
| 每票计划 | 128 项、512 条展开命令、256 KiB 投影、1 MiB 编码请求 |
| logical key | 1,024 字节 |
| `enqueue_batch` / 单次等待 | 最多 1,024 张票 |
| 投影 / 连接 / 借用至执行总截止 | 100 ms / 2 s / 2 s |
| 等待时限 | 默认 200 ms，最大 30 s，使用单调时钟 |
| 确定事件错误 | 10 次进入 dead；网络和响应不确定改为目标退避 |

同键不同版本不合并；旧版存在死信时，新版等待原票重放或明确退休。这些是工作量上限，不是吞吐或延迟承诺。

## 运维

- 暂停：`set_enabled(name,false)`，提交后等待 `wait_quiescent(token)`。旧会话需已被有效屏障隔离；无法联系目标时可能超时。
- 观测：`stats()` 默认最多返回 16 个在用目标，传名称也可查退休目标；`database_stats()` 提供全库配额、worker 启动/最近 sweep 和发现延迟。监控最老 pending、下次重试、失败、dead 和容量。`pg_monitor` 只能查脱敏聚合，不能读原表或 logical key。
- 重放与退休：修复事件错误后用 `replay_dead_letter(target,max_rows)` 重放该目标原票，默认 100、最多 1,000。明确放弃用 `retire_receipts(receipts,reason)`，须先完成暂停屏障；原因满足 `^[a-z][a-z0-9_]{0,63}$`。空的已暂停目标可用 `retire_target(target,reason)` 退休，名称不可复用。
- 轮换：原子替换凭据文件并 `reload_credentials()`，只使材料变化的目标重连。更换服务身份必须创建新目标名。
- 卸载/离线升级：先停止新入队，处理或明确退休积压；提交 stop 并等 stopped，再移出 allowlist、reload 后操作。
- **提升新主前先隔离旧主的 Redis 写路径。** 逻辑恢复生成新安装身份，保持 paused，不带旧回执。

队列有硬配额。入队同时预留未来终态回执空间；耗尽或并发预留冲突会报 `53000`，业务事务整体失败，不静默丢弃 pending/dead。容量使用 `configure_limits('{"active_rows":...,"active_bytes":...,"terminal_rows":...,"terminal_bytes":...}',target)` 配置，省略 target 为全库。容量分 16 个预留桶，竞争或碎片可能保守报 `53000`，需重试整个业务事务。默认 active 每目标 65,536 行、每库 262,144 行，估算字节预算为行预算 ×1,536；terminal 行预算为 active 的四倍，每票在入队时预留 256 字节。WAL、索引、autovacuum 和膨胀需另留磁盘空间。

管理员可在当前数据库配置终态保留期：

```sql
SELECT redis_async.set_retention(applied => interval '48 hours', retired => interval '14 days');
SELECT redis_async.database_stats()->'retention';
```

默认 applied **24 小时**、retired **7 天**，从 `terminal_at` 起算。要求正且有限的时长，不接受日历月/年；天换算为固定 24 小时。配置同事务提交，并随逻辑配置备份恢复。缩短窗口会在下一次有界清理时作用于已有终态时间，因此可能使原本保留中的证明过期；延长不能找回已删除证明。每轮每种终态最多删 100 行，暂停/停止 sender 可能延后清理，因此保留期不是精确删除期限。清理后为 unknown；pending、retry、dead 不按该配置过期。

### 离线更新扩展

停止新入队，处理或明确退休积压；提交 stop 并等 stopped，移出 allowlist 并 reload。停止 PostgreSQL，安装匹配 major/CPU 的库及 SQL 后重启，在每个使用此扩展的库通过包内迁移执行 `ALTER EXTENSION pg_redis_async UPDATE;`。核对配置后重新加入 allowlist 并显式启动投递。共享该库的所有数据库均升级后才恢复 sender。SQL 升级保留目标身份、回执、策略和配额；不要在线覆盖已加载的动态库。

## 开发与发布

源码构建使用 Rust **1.99.1**、`cargo-pgrx` **0.20.1**、匹配的 Clang/libclang 和所选 PostgreSQL major 的服务端头文件。Cargo feature 从 `pg15`、`pg16`、`pg17`、`pg18`、`pg19` 中选择一个，默认 `pg18`。下面以 `PATH` 中的 PG18 为例：

```sh
cargo install cargo-pgrx --version 0.20.1 --locked
cargo pgrx init --pg18 "$(command -v pg_config)"
cargo fmt --all --check
cargo clippy --locked --no-default-features --features pg18 --all-targets -- -D warnings
cargo pgrx package --no-default-features --features pg18 --pg-config "$(command -v pg_config)" --out-dir target/package --cargo=--locked
uv run --script tests/integration.py --package target/package --sql-only
uv run --script tests/integration.py --package target/package --redis-image redis:8.12.0-alpine
```

夹具先在独立数据库运行 [pgTAP SQL 契约用例](tests/tap)，覆盖注册、事务/savepoint、权限、精确回执、配额和控制 token；使用 Perl 标准 `prove` 与 `psql` 执行。pgTAP 仅用于测试，安装匹配的 `postgresql-<major>-pgtap` 包即可；从 pgTAP 源码构建时，也可通过 `--pgtap-sql /path/to/pgtap.sql` 指定生成的 SQL。`--upgrade-from /path/to/previous-payload` 可同时验证私有集群离线换库及 SQL 升级。`--sql-only` 仅运行数据库契约，不需要 Docker 或 Redis。

需要断网、丢回复、并发连接、worker 崩溃恢复和主备提升的用例仍使用两个 Redis 容器与受控代理。夹具复制私有 PostgreSQL 安装并创建一次性集群，不接收已有数据库连接串、不向宿主 PostgreSQL 安装文件。测试需要 Docker、OpenSSL、Perl、pgTAP 和 `uv`。[验收要求](docs/acceptance.md)按用例列出前置条件、步骤和预期结果，不记录执行结果。

[CI](.github/workflows/ci.yml) 验证五种 PostgreSQL major 与两种架构的全部十个组合，并对解包后的 DEB 运行验收。`scripts/package.sh` 从 pgrx 暂存目录生成 DEB、二进制压缩包、构建清单和校验和；CI 同时上传完整 target bundle。标签必须匹配 Cargo 版本，版本标签流程在同样验收通过后才发布包。跨 PostgreSQL major 升级需要对应 major 的新包。

Homebrew LLVM 构建可能需要 `CLANG_NO_DEFAULT_CONFIG=1`、`SDKROOT="$(xcrun --show-sdk-path)"` 和指向 LLVM `lib` 的 `LIBCLANG_PATH`。不同 PostgreSQL major/CPU 架构的动态库不可混用。

## 许可证

[MIT](LICENSE)。
