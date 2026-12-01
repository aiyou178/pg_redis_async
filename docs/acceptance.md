# 验收要求与测试用例

本文定义 `pg_redis_async` 的验收前置条件、操作步骤及预期结果，不保存历史执行记录、通过率或构建指纹。用例描述是要求，不表示现有自动化已覆盖全部分支。接口与故障语义以[设计规格](design/pg_redis_async.md)为准，安装、配置和操作入口见 [README](../README.zh-CN.md)。

## 环境与执行方式

- 每个 PostgreSQL **15–19 × Linux amd64/arm64** 组合独立构建并加载匹配的库、SQL 和 control 文件；服务端 minor 不能低于 README 的基线。原生和模拟执行须在任务产物中区分。
- 使用私有安装与一次性 `initdb`、独占 Unix socket，禁止连接已有业务实例。先测 pgrx 暂存包，再对解包后的 DEB 验收；归档安装器使用匹配的 PostgreSQL 环境。
- A/B 必须是两个不同主机身份的真实 Redis 服务，确认不同 `run_id`，分别设置凭据、DB 和 keyspace。一个使用验证服务名/CA 的 TLS，另一个经过可控 RESP 代理；同主机不同 DB 只作补充。
- Redis 版本不是固定门槛。为要声明兼容的目标 server 验证核心命令、ACL、模块与逐出策略；只在涉及 `JSON.SET` 的用例要求该能力，另设缺失能力的失败用例。
- 丢回复、迟到安装和迟到写入用确定的请求/回复同步点注入。跨库调度、进程终止及物理提升必须用真实 worker；SQL 注入状态仅用于纯数据库状态机契约。
- 每例同时观察源数据、精确票和直接读取 Redis 的值/删除/TTL。禁止仅凭计数、最大序号或一次瞬时观察判断完成或“没有发送”。不依赖新业务写入的场景须在观察窗口内保持无新 enqueue。
- 每例隔离配置、故障与键空间，结束时释放代理、进程、数据库、容器及网络；不得改变其他测试或现有实例。

执行入口（替换为该 major/架构的包）：

```sh
# 纯 SQL 契约：pgTAP + Perl prove，不启动 Redis
cargo test --no-default-features --features pg18 --test native
uv run --script tests/integration.py --package target/package --sql-only

# 双 Redis、并发连接与进程故障
uv run --script tests/integration.py --package target/deb-payload --redis-image redis:8.12.0-alpine
# Redis 6.0 B：验证非 PXAT 的绝对过期、基础命令和 Lua 包裹错误
uv run --script tests/integration.py --package target/deb-payload --redis-image redis:8.12.0-alpine --redis-image-b redis:6.0.20-alpine

# 私有集群离线替换旧库，再执行 SQL 升级
uv run --script tests/integration.py --package target/deb-payload --redis-image redis:8.12.0-alpine --upgrade-from target/previous-payload
```

pgTAP 为测试依赖，安装匹配 major 的包，或通过 `--pgtap-sql /path/to/pgtap.sql` 提供生成 SQL。命令中的 Redis 镜像为复现示例，不限定兼容范围。任何入口都不能替代逐例核对下表的全部分支。

## 功能与故障用例

表中每个并列故障都应分别执行并清除；例如坏 CA、错误服务名和坏 AUTH 不能只任选其一。容量和调度时限在运行前明确，不能在观察结果后放宽判据。

| ID | 前置条件 | 操作步骤 / 故障注入 | 预期结果 |
| --- | --- | --- | --- |
| A01 | 新安装；allowlist 为空；具备克隆模板库的权限 | 新安装、无 allowlist/目标/消费者注册；克隆模板库 | 扩展 inert，无 Redis 外发；模板 worker 拒绝启动。显式注册测试库后才有发送 |
| A02 | 独立 A/B 服务；不同凭据与 DB；投影已注册 | A/B 两主机、不同凭据与 DB；仅向 A 入队，再双目标入队 | 只有明确目标更新，正确 SELECT；未订阅命名空间不变；补测同主机不同 DB 无串库 |
| A03 | 健康 A；可独立改坏 B 的 TLS、AUTH 和 DB 配置 | 未知名字、目标身份修改、TLS 名称/CA 错误、坏 AUTH、坏 DB | 未知/非法配置明确失败；握手故障目标不发送且不回退，另一个目标继续；无 localhost/default/匿名连接 |
| A04 | 业务触发器双目标入队；独立观察连接 | DML+双目标入队后保持事务打开，再 ROLLBACK；提交另一个事务 | 打开与回滚事务均无发送；只有真正提交的行可见；回滚 ticket 为 unknown，序号空洞不妨碍恢复 |
| A05 | 可查询原连接收集票与另一连接可见性 | 顶层入队，SAVEPOINT 后再入队并 ROLLBACK TO；另测 RELEASE 后顶层回滚 | 仅最终存活行收集/发送；已撤销子事务票不能误报 applied；无子提交泄漏 |
| A06 | 两条可控事务连接；同键 v1/v2 投影；热键积压 | T1 先分配小序号延迟提交，T2 大序号先提交，再提交/回滚 T1；另测同 key 存在 v1/v2 两版本及热键大积压 | 先应用 T2 不使 T1 获确认；T1 真提交后被发现且重新投影；不使用水位跳过。同 key 不同版本不合并且旧版不覆盖新版；热键批内吸收逐票确认 |
| A07 | A/B 已正常投递；B 网络可独立阻断 | 阻断 B 连接，同时向 A/B 持续提交 | A 在预先设定的健康预算内继续；B 独立 backoff，不耗每行 poison 次数。A-only wait 成功；双目标 wait timeout 列明 B pending |
| A08 | A07 的原始积压仍在；停止新业务写入 | A07 后停止所有业务写入，恢复 B 网络 | 周期 sweep 自主发现并恢复 B；无需新事务/NOTIFY；最终 B 与源当前状态一致，A 不被无故重放 |
| A09 | 可控 DNS、TLS 和读回复故障；至少两个业务库 | 阻断 B 的 DNS、TLS 握手或读回应，使它耗满 deadline | A 的调度不等待 B 的阻塞调用；证明 DNS/TLS 同样有界。其他 DB 超 slots 时轮转继续 |
| A10 | 源有更新、删除和过期状态；代理可停在发送边界 | 投影后、Redis 发送前修改/删除源；失败后再重试；含过期/撤销对象 | 下一次尝试重新投影，最终旧正值消失；不把源事务/上次 payload 当权威。新提交有自己的票 |
| A11 | 代理可在 Redis 执行后扣住回复；投影可重试 | Redis 已执行后丢回复；同时再提交新状态，重试并直读值/TTL | 未拿回复的票不提前 applied；重复替换/删除和脚本幂等，最新状态收敛；不出现重试计数器副作用 |
| A12 | 代理可延迟写入与 epoch 安装；管理员已初始化持久 fence | 旧连接请求延迟至新连接更新后；另丢 fence 安装回复 | 旧会话写被 fence 拒绝，不能覆盖新状态；不明安装不发送业务写，迟到 token 不使旧业务会话复活；否则 O3 未通过 |
| A13 | 两个独立票；其中一票多操作可部分执行后报错 | 在一票内先做可成功写入、再触发运行错误，另一票执行正常计划；检查完整 Lua 回复；若实现引入 pipeline/MULTI，再分别注入其逐命令/EXEC 内部错误 | 仅完整成功票 applied；不把外层回复当全部成功；部分执行可重试修复。原子组不被其他客户端穿插，但不假定运行错误会回滚 |
| A14 | 可清脚本缓存、限制命令/模块；可修复 poison 投影 | 清 SCRIPT cache、禁用模块/命令、制造 WRONGTYPE/投影异常 | NOSCRIPT 受控重建会话并重载；确定错误按身份到 dead，无错误 ack；健康身份/目标继续；修复并只重放指定目标票 |
| A15 | 原入队连接和同库同登录的另一池连接 | 收集票后 COMMIT，将连接还池，用同数据库另一池连接等待 | 精确 A/B 票可查；无连接局部依赖。空数组/非法票参数报错；同事务等待、RR/Serializable 明确拒绝 |
| A16 | 各回执状态可构造；有独立取消连接和可控唤醒 | 覆盖 pending、dead、retired、`unknown(reason=not_found)`（包括终态已被清理的票）；wait 超时/取消及丢唤醒 | 只有全 applied 成功；terminal 与 timeout 可区分；单快照联合查表可见后续 ack；取消不撤销业务，unknown 不伪装成功 |
| A17 | B 曾获准写入；A 健康；B 可暂时断网 | 暂停 B 提交后立即检查，再等具体 generation quiescent；继续向 A/B 入队 | 暂停后不取新 B batch；返回 quiescent 前允许已有 in-flight，之后旧 B 会话无有效写；A 继续，B 行保留，resume 无新业务写即可恢复 |
| A18 | A/B 使用不同凭据和 CA | 只轮换 B，在轮换时使旧凭据失效并注入取材失败。0.0.2 使用文件引用，ABI 3 使用 D04 的库内轮换 | 仅 B 重连，A 继续投递。失败保留原端点与认证/TLS 要求，未确认的 batch 重新投影，日志脱敏 |
| A19 | B 有各状态工作；可创建新身份 C | B 存在 pending/dead/applied 时尝试改 host；改用新名 C 并消费者回填 | 原地重定向被拒；旧票仍属 B，C 新票与旧票分离。退休要显式处理存量；名称不复用 |
| A20 | 测试专用进程；可在投影、发送、回复和 ack 边界暂停 | kill sender：投影后、socket 写后、回复后、PG ack 提交前/后；restart PostgreSQL；触发错误路径析构 | 未确认行留在 `outbox_active` 无需恢复处理租约即可重试；已 applied 不伪回退；无新业务写也恢复；唯一 sender/旧会话隔离成立，且无 `Drop` 二次 panic abort |
| A21 | 多个允许库；worker slot 可受控耗尽；持久 stop 已提交 | launcher 重启/slots 满、数据库 stop 后全 PG 重启、数据库掉线 | allowlist 自主发现但尊重持久 stopped；不重复活动 sender；显式 start 后恢复，无永久 processing；发现失败可观测 |
| A22 | 物理备库；可确认 WAL replay LSN；可隔离并停止旧主 | PG recovery/standby 启动；先隔离旧主再提升；对照不隔离旧主的禁止场景 | recovery 无 Redis 写；提升后仅新主发；运行手册要求隔离证据，不能宣称扩展自动防双主。异步复制缺失事务后触发重建流程 |
| A23 | 独占 Redis 键空间及可恢复的 PG/Redis 测试备份 | Redis 重启/清空、PG 恢复旧备份，各有 applied 历史票 | 历史 applied 不冒充当前完整缓存；用新票回填并处理孤儿。旧备份客户端票作废；无全库 FLUSHDB |
| A24 | 多并发 DML 连接；小行/字节配额；B 可长期离线 | 多并发入队（含 `enqueue_batch`）达到目标/DB 硬配额，含 savepoint rollback；B 长期离线 | 配额并发安全且无单行锁串行瓶颈；backpressure 下超限 DML 整体失败，双目标无半提交；另测 evict_oldest_applied 最短保留和 fail_open_resync 的空票/持久重建标志；不静默丢已有 pending/dead；健康目标共享容量风险可观测 |
| A25 | 不同终态时间；pending/retry/dead 与长等待并存 | 人工推进清理期限，构造长等待、dead 和未到期票，持续触发 `receipt_terminal` 清理 | 保留窗口兑现；只清到期终态，dead/pending/retry 不清；清理后仅更新时间型观测边界，旧票统一返回 `unknown(reason=not_found)`；清理有界且无额外墓碑表膨胀 |
| A26 | app、stranger、receipt-reader、monitor、sender 角色分离 | 普通角色尝试任意 enqueue/目标/脚本、原表 DML、跨主体票查询；`pg_monitor` 查 `stats` 与原表；RLS 与 definer 搜索路径攻击 | 最小授权生效；监控角色仅可查 `stats` 不可见 `logical_key`；无秘密泄漏；`SECURITY DEFINER` 触发器以 `session_user` 归属并允许跨池等待 |
| A27 | 消费者自建触发器及版本化投影；可并发分页回填 | 消费者自管触发器/投影函数与 logical-key 生命周期，订阅或版本变更期间并发回填，计划超限 | 扩展不猜业务规则；消费者为每个显式目标和需要失效的 key 产生精确票；超限明确失败不截断；回填完成与已应用是两个判据 |
| A28 | 测试库开启 max_prepared_transactions | 入队后尝试 PREPARE TRANSACTION；再回滚并恢复正常 DML | V1 明确拒绝，不出现未提交发送或无法回收控制状态；后续事务可正常工作 |
| A29 | 存在活跃 sender/未终结工作；可安全销毁一次性库 | 卸载/升级前检查存量与投影版本；销毁测试库并重新启动 launcher | 未终结工作/活跃连接时禁止危险卸载；停、隔离、移除发现后可安全 drop，不自动重连旧测试目标 |
| A30 | 并发查票连接；密集 ack；可逻辑恢复到新库 | 高并发 ack 迁移 `outbox_active -> receipt_terminal` 时持续执行 `receipt_status`/`wait_synced`；另测 `pg_dump` 逻辑恢复到新库 | 单快照查票全程零假 `unknown`；逻辑恢复的新库默认 inert、不自动向旧目标发送，也不带入旧库有效回执 |
| A31 | 独占 A/B；可用 CLIENT LIST/KILL；min=0 和多连接池 | min/max 配置、相同值、NULL/负值/越界、savepoint rollback、仅 B 缩容、杀死连接；用 CLIENT LIST 观察实际连接 ID；设置 min=0，停止所有 enqueue，等待 60 秒空闲窗口及 5 秒检查周期后再入队 | min/max 生效且有界、健康连接复用、B 旧连接关闭而 A epoch 不变；min=0 可按需连接；修复不突破上限；多连接下丢回复/迟到写入仍 fencing；无新写入时池仍回收超出 min 的空闲连接，重新入队可按需补连且不安装旧 epoch |
| A32 | 管理员/普通角色；终态及活跃状态；可逻辑 dump/restore | 设置/回滚保留窗口，终态跨过独立窗口，缩短/延长、逻辑 dump/restore；覆盖零值、负值、NULL、无限值、日历月/年和清理 batch 边界 | applied/retired 独立过期，清理后 unknown，不删 pending/retry/dead；预算准确；配置恢复但 sender 惰性；无限/日历月及非正值拒绝；普通角色不可修改；回滚恢复旧配置；清理从 1,000 行自适应至 10,000 行/轮，软时间预算可配置；完整过期日分区可 DROP；增长窗口不能恢复已删除证明 |
| A33 | 匹配 major/CPU 的已发布 ABI 2 包与当前 ABI 3 包；allowlist 为空或已安全移除 | 私有安装先启动旧布局，保留 pending/dead/终态与配额，暂停封印停止后换当前库并执行 SQL 升级 | 版本匹配、目标/终态回执/授权/配额保留；保留原池配置、免认证与 TLS 要求，按 D07 逐个启用；新管理 API 非 PUBLIC；不自动恢复投递 |
| A34 | 新安装，终态表只有真实 sender 写入；不由管理员写终态或执行 VACUUM/ANALYZE | 首票 applied 后停止 enqueue，从独立连接观察子分区 `pg_stat_all_tables.n_tup_ins`；功能测试将 autovacuum naptime 缩为 1 秒，并临时降低该分区的插入 vacuum/analyze 阈值 | sender PID 不变、无新 enqueue 时累计统计仍发布；autovacuum_count 与 autoanalyze_count 增长；测试恢复分区 reloptions。不能依赖 sender 退出才发布统计。基准保持默认 naptime，分开记录扩展表/索引与业务表占用 |

<a name="destination-cases"></a>

## 数据库级目标提案的验收用例

D01–D08 对应[设计规格第 5.2 节](design/pg_redis_async.md#database-destinations)，适用于ABI 3。使用两个一次性业务库及上文的独立 Redis A、B。SQL 约束可用 pgTAP 验收，投递与轮换须同时观察 Redis 连接、写入和 PostgreSQL 的精确回执。直接升级须从已发布的 0.0.2 安装开始。

| ID | 操作 | 预期结果 |
| --- | --- | --- |
| D01 库内路由 | 不设置 Redis 凭据文件。在库一用 `add_destination` 将 `east`、`west` 分别绑定到 A/DB2 和 B/DB5。在库二用 `east` 绑定到 B/DB6。分别使用独立账号，启用后按名字执行 `mark_dirty` 和 `enqueue`。再向未知名字投递。 | 只有明确选中的 Redis 主机和逻辑库出现相应的值。两库同名目标的池、凭据和回执互不相通。未知名字报错。 |
| D02 注册与回滚 | 注册后顶层回滚，及在 savepoint 中注册后 `ROLLBACK TO`。并发重复提交相同注册，并验证固定快照（`REPEATABLE READ`）拒绝。分别尝试同名异配置、与升级后尚待补录的目标重名、异名同端点、复用退休名称、注册第 17 个未退休目标，以及显式 `null`、错误 JSON 类型、`disabled` 搭配 `tls_server_name`、`batch_keys > batch_rows`、`min_pool_size > max_pool_size`、`max_inflight_batches > max_pool_size`。 | 回滚不留目标行、私有材料、运行槽或配额槽。相同配置只建一份，重复调用不改代次与启停状态。冲突、固定快照与校验错误均原子拒绝。已停用目标计入 16 个名额。新目标在显式启用前不连接 Redis。 |
| D03 认证与 TLS | 用 ACL 账号、仅密码、显式 `none`（含 `none` 搭配 `verify_full` 私有 CA/mTLS）分别连接匹配的端点。在 `verify_full` 下用库内私有 CA 和客户端证书/私钥连接 mTLS 端点。再测试缺密码、`password` 模式附带 `username`、`none` 模式附带账号密码、缺半对证书、畸形 PEM/不匹配证书私钥/超长材料、`disabled` 附带 TLS 材料、文件引用混入库内配置、未知字段、合法但未签发服务端的错误 CA/错误服务名和 Redis 拒绝的密码。 | 三种模式分别发送双参数、单参数或零条 AUTH（`none`+mTLS 仅完成证书认证、不发 AUTH）。结构、类型、大小与本地 PEM/密钥对错误在 SQL 写入前原子拒绝。信任或认证错误只使该目标退避，无匿名重试、明文重连或跨目标投递。 |
| D04 在线轮换 | 保持 A 投递，对 B 重设相同材料，再在 savepoint 内轮换后撤销。分别对已停用且封印的目标、未知或已退休目标、固定快照调用轮换，尝试 `wait_quiescent(rotate)`。让 B 有未确认工作，提交错误密码，停止 B 的业务写入再修复。待既有积压收敛，保持 B 配置代次不变，新入一张会写入可识别新值的票。分别扣住旧回复直到代次切换、扣住旧请求直到新 fence 生效。单独重启 sender 检查代次。 | 相同值和回滚均保留池及代次。已停用封印目标保持 `sealed = generation`。未知或退休目标、固定快照及 `wait_quiescent(rotate)` 均拒绝。每次材料变更只推进 B 一个代次，重启后仍一致。迟到回复不能确认仍待处理的票，新 fence 拒绝旧 token。错误密码期间保留工作，修复后清除退避并自行收敛。新票为 `applied` 且 B 出现该新值。轮换期间 A 的连接和代次保持稳定。 |
| D05 凭据可见性 | 用扩展协议绑定带唯一标记的账号、密码与私钥。用应用、监控、sender SQL 角色及实际投影尝试读私表、调用取密或配置入口。另用继承了私表读权的 sender 角色尝试启动。检查 `_settings()`、`stats()`、投影 context、回执、扩展错误和日志。在配置连接、代理及审计器关闭参数值记录后，检查活动语句与成功、失败语句日志。 | 仅获授权者可配置，无 SQL 可调用的取密函数。普通投影取不到材料，拥有私表读权的 sender 无法取得运行资格。非敏感字段白名单包含 `credential_source='database'`、`security_configured`。各观测面无账号、密码、PEM 或材料摘要，校验错误不回显输入。 |
| D06 逻辑恢复 | 对同时含 ACL、仅密码、显式免 AUTH 及免 AUTH 配私有 TLS 材料的目标及积压的 ABI 3 库作普通 `pg_dump`，还原到新库。核对归档、私表、`extconfig` 与 `stats()`。恢复 allowlist、尝试同名 `add_destination` 并逐个尝试启用。再用 `set_destination_security` 仅为 ACL 目标补录，准备新安装的 fence、显式启用并回填。 | 归档保留端点、池和策略，不含私表数据、用户名、密码、PEM 或材料摘要。各目标均停用。裸免 AUTH 目标已配置，相同注册幂等，显式启用并准备新 fence 后无需补录即可投递，线上零条 AUTH。免 AUTH 配私有 TLS 材料的目标仍为 none，缺材料拒绝启用；补齐后只完成 TLS 认证。密码/ACL 目标缺材料时同名注册冲突、拒绝启用；补录后才可连接，旧安装的票不能证明新库回填成功。 |
| D07 既有目标逐个恢复 | 在 0.0.2 配置带文件引用的 A 和免 AUTH 的 B，保留 pending/retry、dirty、dead 及未过期终态票。封印旧 writer、停止 sender、移出 allowlist，停机替换预加载库。用已登记的外部依赖触发升级失败，移除该依赖后在原业务库重试。升级后仍向未补录的 A 入队。直接启用 B，核对无需补录且 Redis 未收到 AUTH；再对需要私有 CA 的免 AUTH 目标及原凭据引用目标分别回滚和提交补录；重启 sender 后停止业务写入。最后处理完 B 的存量并封印，分别回滚和提交退休。另从旧逻辑归档按匹配版本恢复，再走同一升级流程。 | 升级失败保留原 ABI、对象及数据，新 sender 跳过 ABI 2 库。原地升级保留安装身份、fence 历史、池、投影与读票授权、配额和原票，`extconfig` 与全新安装一致。全部停用。B 明确免 AUTH 且无需私有 TLS 材料，已具备启用条件。需补录的目标不能启用，回滚补录后仍保持该状态。B 显式启用后自行处理积压，原 `(target,seq)` 可查。A 的新旧工作保留，死信不被重放。B 退休提交才删除私有行，历史票仍归 B。逻辑恢复使用新安装身份，按 D06 重新补录并回填。 |
| D08 退役的文件及 GUC 入口 | 对全新安装和升级的 ABI 3 库，核对第 5.2 节列出的旧 GUC、表列和 SQL 签名。在旧路径放置含 A 有效凭据的文件，记录扩展进程是否打开它。分别在启动、SIGHUP、强制重连和重启时提供有效、错误或不存在的旧路径。尝试旧 SQL 接口及新接口中的 `credentials_ref`/`ca_ref`。B 使用正确的库内材料，A 依次处于未补录、库内密码错误和已修复三种状态。 | 扩展不注册 Redis 凭据 GUC，旧表列和签名均已移除，新接口拒绝旧引用。即使 PostgreSQL 保留旧设置的占位符，测试文件的打开次数也为零。未补录的 A 无 Redis 连接，库内密码错误时保留工作，修正后自行恢复。单独修改旧文件并 SIGHUP 时，B 的池和代次保持稳定且继续投递。`pg_redis_async.databases` 仍控制 worker 发现。 |

## 构建、打包与升级用例

| ID | 前置条件 | 操作步骤 | 预期结果 |
| --- | --- | --- | --- |
| P01 | 锁定工具链与依赖；十个 major/架构组合 | 各自执行 release 构建、Clippy、格式和脚本静态检查；生成 target bundle，再从 bundle 组包 | 库与 PG major/CPU 匹配；构建不改锁文件；bundle 可独立用于组包 |
| P02 | pgrx 暂存产物与打包脚本 | 生成 DEB、tar.gz、BUILD.json、SHA256SUMS；解包并核对路径和内容 | 文件名与清单版本一致；库/SQL/control 与暂存内容一致；包含适用升级 SQL |
| P03 | 匹配与不匹配的 PG major/minor、CPU 测试环境 | 先校验 checksum，再执行归档安装器；分别使用过低 minor、错误 major 和错误 CPU | 匹配环境正确安装；不匹配环境在写文件前拒绝；不向宿主现有 PG 安装文件 |
| P04 | Cargo.toml、Cargo.lock 与版本标签 | 校验一致标签；再尝试不匹配标签 | 一致时允许构建；不匹配时发布流程在构建/上传前失败 |
| P05 | 旧布局私有安装，已安全封印停止，保留 pending/dead 工作 | 停机替换动态库；重启；执行到当前 ABI 的 SQL 升级；再检查权限和配置 | 目标身份、终态回执、策略、配额和既有池配置保留；免 AUTH 恢复规则见 D07；新接口非 PUBLIC；不会自动恢复投递；新库与 SQL schema ABI 兼容 |
| P06 | CI 提取后的 DEB，真实 A/B 服务 | 以该 DEB payload 执行 SQL 与真实服务用例，再生成发布附件 | 验收加载的是待交付库；附件 checksum、构建清单和 payload 对应；不能用另一产物的结果替代 |

## 性能与容量要求

分别覆盖无扩展基线、单目标、双健康目标、B 故障、B 恢复、大死信队列、持续清理及多库 slot 竞争。负载应包含不同键、热键、多个投影版本和大小边界。

需要测量业务 enqueue/提交额外耗时，逐目标 commit-to-ack 的 p50/p95/p99，健康目标及跨库最长调度等待，积压增长/恢复吞吐、连接数量、WAL、索引、bloat、autovacuum 和磁盘占用。测量前声明容量和健康预算；实现的 batch/deadline 限值不构成吞吐或生产延迟承诺。

## 自动化入口与交付要求

| 范围 | 入口 | 使用边界 |
| --- | --- | --- |
| 注册、权限、事务/savepoint、精确回执、容量、控制 token、池配置与 retention | [tests/tap](../tests/tap) | 用 pgTAP 断言 SQL 契约；不能代替真实投递 |
| 双目标投递、乱序提交、断网/回复丢失、恢复 | [integration.py](../tests/integration.py)、[proxy.py](../tests/proxy.py) | 真实 Redis；读取两端结果 |
| review 后续的 launcher/分区/原子配额/缓存见证/DNS/进程资源生命周期 | [review_followup.py](../tests/review_followup.py) | R12–R18；Linux DNS 使用私有 libnss-wrapper 环境，不修改宿主 DNS |
| 作用域 overflow、试探淘汰回滚与最终限额发布 | [010_admission_policy.sql](../tests/tap/010_admission_policy.sql)、[review_admission.py](../tests/review_admission.py)、[native.rs](../tests/native.rs) | R22；纯 SQL 优先 pgTAP，真实并发用无 allowlist 的一次性业务库，CAS/发布顺序调用生产 Rust helper |
| 编译器、Redis 错误分类、I/O panic/饱和退出 | [native.rs](../tests/native.rs) | 独立 Rust 测试二进制加载实际网络/编译器源文件，不调用 PG API |
| 身份、RLS、版本与服务替换 | [boundaries.py](../tests/boundaries.py)、[identities.py](../tests/identities.py) | 真实 sender 身份及独立连接 |
| 连接池与空闲维护 | [pooling.py](../tests/pooling.py) | 用真实连接 ID 观察复用、缩容、回收、补连和上限 |
| 配额并发、崩溃、逻辑恢复、主备 | [cases.py](../tests/cases.py)、[topology.py](../tests/topology.py) | 进程级故障与旧主隔离；无生产连接 |
| 离线升级 | [upgrade.py](../tests/upgrade.py)、[upgrade.sql](../tests/upgrade.sql) | 停机换库后通过 pgTAP 检查升级状态 |
| 安装器兼容性 | [test_packaging.py](../tests/test_packaging.py) | 覆盖版本、major、CPU 拒绝行为 |

执行产生的结果保留在 CI/任务产物中，关联源码提交、PG/Redis/工具链版本、构建参数及 payload 校验和；每项标注通过、失败、未执行或分支未覆盖，并附故障点、SQL/两端 Redis 观察与清理信息。这里的入口映射只帮助定位自动化，不表示 A01–A34 或 P01–P06 已实现、已执行或通过。发布评审逐项对照要求处理未覆盖分支，不把历史版本结果外推到当前版本。

## 设计评审回归用例 R01–R25

以下要求对应 [design-review-spec.md](design-review-spec.md)，不是通过记录。SQL 状态机优先放入 pgTAP，网络/并发/主备必须用真实服务。测试程序中的单个场景不能替代同一行其他故障分支。

| ID | 操作与前置条件 | 预期结果 | 自动化入口/需扩展分支 |
| --- | --- | --- | --- |
| R01 | broken v1 到 dead，激活 v2、同键新票，保留原 dead | v2 可取/应用；旧 dead 不阻塞；过期 revision 不可重放覆盖 v2 | 007_review_contracts.sql 的 SQL 取批断言；实际 Redis 的 v2 值须同时核对 |
| R02 | 64 个 backend 入队并持有事务 300 ms，同时投递早先积压；部分回滚 | 无错误的 53000、无 ACK lock timeout/死锁，提交/回滚后计数准确 | review.py 的 64 方 barrier；再测 100/1,000 writers 容量配置 |
| R03 | A/B replay、finish、clean、configure_limits 并行 | 无 AB-BA；共享容量、状态与 logged 表一致 | review.py 多连接；额外覆盖 retire/config 同批并发 |
| R04 | ACK/net 的 SPI 更新注入 abort、锁超时；0.0.2 同测文件摘要更新，ABI 3 的库内材料回滚见 D04；网络 task panic、坏 metadata | 未确认不假 ACK、50–250 ms 本地退避、凭据 cache 只在提交后更新、稳定错误与 SPI abort 指标 | review.py ACK/net 与目标材料触发器 和坏 metadata 注入；io.rs 含 JoinError/self-pipe 用例，须分别执行 |
| R05 | 物理 standby 含 allowlist；有效库加 >63 字节/超额兄弟条目；SIGHUP/start | standby 无 sender fork storm；有效库继续；资格退避有界且可重置 | topology.py / review.py；无维护库依赖；另测缺失/模板/不可连接条目 |
| R06 | 原生与 Lua ERR 包裹 OOM/READONLY/NOPERM、maxclients/CROSSSLOT/未知代理错误，包括 fence GET ACL | 目标退避，待 `_result_batch` 或重试状态落地后再断言健康票不增长 `event_attempts`、不变 dead；ACL 与 fenced 区分 | delivery.rs 单元场景、review.py RESP/真实 Redis OOM/replica/ACL 故障（避免在代理仅写出错误帧后立即抢跑断言）；Redis 各版本仍逐项要求 |
| R07 | hostname、min=4、20 ms RTT，停止新入队等待补连；重复投递 | 四个闲连接持续驱动；无 dns_pending；热连接单身份只有 EVALSHA，无 checkout EVAL/重复 COMMAND | review.py / pooling.py；pipeline 的包级 RTT 另测，不由命令计数推断 |
| R08 | 已 quiescent 后调池/凭据/安全；先移 allowlist 再离线 stop；带 queued/dead 升级 | 已安全 seal 保持；无未隔离 writer 时无需 worker 也可 seal；升级不要求清空工作 | 007_review_contracts.sql、upgrade.py/sql；实际曾写入会话仍需网络 barrier |
| R09 | STABLE 调 VOLATILE 写 helper；缺函数/摘要/权限/异常/超时/NULL/超大/非法计划 | READ ONLY 阻写、各稳定诊断码正确、timeout 不泄漏、配置错另计 config_errors | review.py 的真实诊断场景、007 SQL、plan.rs；所有诊断分支分别断言 |
| R10 | CONFIG ACL 禁止、password-only AUTH、mTLS；显式 allkeys/cache mode；丢 bootstrap 回复。0400 文件 symlink 仅用于 0.0.2 夹具，ABI 3 的凭据路径见 D03/D08 | 配置模式生效、无降级；严格模式仍失败关闭；cache 模式断言 `cache_cold_events >= 1` 与持久 `resync_required`、弱保证可见 | review.py managed_cache / mutual_tls；review.py 覆盖缺失/过期/不受信客户端证书；review_followup.py 覆盖 bootstrap 丢回复见证与确认后恢复 |
| R11 | 六个业务库、max_workers=2；先一忙五闲，再三忙 | 无固定 5 秒 SIGTERM；待派发库公平获得服务；已派发 batch 平滑结束；闲库周期探测 | review.py many_databases + topology.py；长 batch drain/slot 完全耗尽另测 |
| R12 | 空 `databases`、未设 `maintenance_database` 启动 `shared_preload_libraries='pg_redis_async'` 后执行 `CREATE DATABASE`；另测 allowlist 含尚未创建库 | `CREATE DATABASE` 立即成功；launcher 不占用 `template1`，对不存在库不发生崩溃循环（对应 F-15） | review_followup.py::launcher_startup，经 integration.py 的初始空 allowlist 路径执行 |
| R13 | 0.0.1 库保留 pending/dead/applied/retired，封印停止后离线替换库并直接升级到 0.0.2；升级后设置 pool/retention、注入 resync_state，再 pg_dump/pg_restore 到新库 | 单跳路径无 `42P13`（`_seal` 返回类型与 `_finish` 参数名变更均正确重建且 sender 权限完整）；旧工作/配置保留、池约束齐全；迁移目标具显式 `quota_policy` 行；extconfig 与全新安装完全一致；恢复后池/保留配置存在，terminal 两份账本/净视图与 resync_state 为空，_quota_init 的 applied=0、retired=0、sender inert（对应 F-16、F-34、F-35） | upgrade.py / upgrade.sql；0.0.1 不含 resync_state，不在旧格式下注入；须加载实际旧/新二进制、校验 sender `_seal` 权限并比较配置集合 |
| R14 | 在模拟 UTC 跨日切换及过期分区清理期间，对 `receipt_terminal` 持有 >1.5s 读事务；让 waiter 已完成 pending 查询并停在 latch 后，另一连接 ATTACH 新分区并迁移该票 | `_result_batch` 不报 `23514` 或 `55P03`；跨零点插入落入正确分区，不中止已应用 ACK；空分区树及已有分区时，正在等待的精确票均不得出现假 unknown（对应 F-17） | 008_review_followup.sql、review_followup.py::partitions 与 database.py::receipt_partition_visibility；重复新日分区发布；NOWAIT 忙则推迟整区 DDL |
| R15 | 活跃事务持有 `enqueue('a')` 时新增目标 `'c'`；单事务循环触发 `fail_open_resync` 同时另一会话入队健康 `'b'`；持事务 >1.5s 触发 `evict_oldest_applied` | 零 `40P01` 死锁、零跨目标 `SHARE ROW EXCLUSIVE` 停顿、零库级配额虚占饿死 `'b'`、零 sender `1970651255` `lock_timeout` 中止（对应 F-18） | review_followup.py::quotas 覆盖跨目标局部淘汰（`review_trim` 与 `'b'`）；同目标当日分区热点锁与库级跨目标回退见 R20 / F-29 |
| R16 | `auto_bootstrap_cache` 下重建、暂停、`acknowledge_resync()` 后不重启 Redis 重新启用；`strict_persistent` 切 `auto_bootstrap_cache`；测 `wait_quiescent`/`wait_worker_stopped` 唤醒耗时 | 普通重连/重启投递后 `resync_required` 保持 `false`，仅真正缺 fence bootstrap（`ok==2`）置 `true`；模式切换有明确行为；seal/退出通过 latch 唤醒（<50 ms，对应 F-19、F-20） | review.py managed_cache 与 review_followup.py::cache_and_waits。先确认 waiter 已休眠。目标暂停从该 generation 的 seal 事务提交记录计至 PostgreSQL 返回 `quiescent`，使用同一数据库时钟。另测停止 sender 的 waiter |
| R17 | `min_version` 对 Redis `"00005"` 写入 `"10"`；编译 257 字段 `hset`；`json_set` 子路径 TTL 与 Redis 6.0 `Expiry::Absolute`；注入 `"ERR bloom filter error"` 与 `min_pool_size=0` 按需 `fenced`/`auth` 失败；DNS IP 切换 | `"00005"` 正常更新为 `"10"`；>512 参数本地报 `plan_limit_exceeded`；`"bloom"` 不误判 `oom`；后台补连与直接返回均保留真实错误码，借用等待者被唤醒，不静默转为池超时；目标失败立即失效 DNS 缓存（对应 F-21、F-22） | native.rs 的实际 plan/delivery 单元场景与 review_followup.py wire_plans/on_demand_pool/dns_failover；按需补连通过 min=0/max=2 持有首连接后创建第二连接，不等待 idle reaper |
| R18 | 在途 batch 期间触发目标 generation 变更；注入 `project_batch` 外层 SPI abort；启用显式 `canonical` guard 运行 `boundaries.py`；验证 B01 非串行化 RTT 代理 | `stats().in_flight` 复位 `false`；外层 SPI abort 仅短暂退避不增 `event_attempts`；`boundaries.py` 通过；B01 多键 pipeline 约 1 RTT/batch 而非 N 倍串行 RTT（对应 F-23、F-24） | boundaries.py、review_followup.py runtime/resource_lifetime/pipeline_delay、native I/O 饱和退出与 benchmarks.py |
| R19 | 在 PG15、PG16、PG17（及 PG18–19）编译加载扩展；用合法 `client.crt`/`client.key` 及缺失/过期/不受信证书运行 `mutual_tls()`；在首个 1s metered 刷新前执行 `managed_cache()`，并在 `PATH` 不含 `pg_ctl` 时运行 `unextended_cluster()` | PG15–19 均无 `pg_sys::GETSTRUCT` 编译错误；`mutual_tls()` 正向与全部负向用例通过；`cache_cold_events` 查询不因 `None` 抛 `TypeError`；无扩展基线正确解析 PG 二进制路径（对应 F-25、F-27、F-30） | PG15–19 Actions 矩阵、review.py 的正确 client.crt/coalesce 及 benchmarks.py 显式 pg 路径与独立子进程 PATH；分别按前置条件执行 |
| R20 | 会话 A 持未提交删除 credits 或事务局部提额时，并发会话 B 在紧配额下入队；在开启 >1.5s 的业务事务中触发同目标当日 UTC 分区 `evict_oldest_applied`，同时 sender 向该目标写入 ACK；库级 `evict_oldest_applied` 下由目标 A 占满终态配额，0 applied 行的健康目标 B 入队 | 会话 B 零误拒（无错误 `53000` / `fail_open_resync`）；同目标当日分区淘汰期间 sender ACK 零 `55P03` 超时中止；目标 B 触发库级跨目标回退回收并成功入队，受保护 floor 的其他目标证明保留（对应 F-26、F-29） | admission.rs 用同一生产算法确定性插入 CAS/复核间的私有 credits；review_second_round.py private_credits/same_target_eviction/database_eviction、009_second_round.sql 的事务性双账本；分别按前置条件执行 |
| R21 | 在 sender 读取 `_settings()`（`desired = 'stopped'`）至退出置位 `s.stopped = true` 的窗口内并发提交 `request_worker_start()`；反复在顶层或 savepoint 回滚目标注册（0.0.2 用 `configure_target`，ABI 3 用 D02 的 `add_destination`）；传入 `terminal_bytes < 256`；单目标短 `p.defer`；并发修改不同限额字段 | worker 保持活跃或立即重启，不出现 `desired='active'` 且 `s.stopped=true` 的假死；回滚不泄漏共享槽、复用后计数为零；`terminal_bytes < 256` 明确拒绝；deferred 到期无额外 250ms 闲等；并发部分限额修改均保留（对应 F-28、F-31） | review_second_round.py stop_start 用 advisory gate 拦住最终 stop 快照，scope_rollback/deferred_target/configuration_serialization；009_second_round.sql 覆盖 savepoint 槽位、256 字节边界、双账本回滚与权限；分别按前置条件执行 |
| R22 | 分别耗尽 active_rows/active_bytes/terminal，多维同时不足及零增量；组合 DB/目标的 backpressure、evict、fail-open、显式/缺省策略（含双作用域同时终态满 `[4,4]` 下 backpressure+evict 与 fail-open+evict、目标自身无合格证明时的 `[4,4]`、仅配置库级 `set_overflow_policy(NULL,'evict_oldest_applied','0 seconds')` 时未配置目标的 floor 继承）；在 DELETE 开始后用另一个 backend 填满活跃容量并提高终态限额；同一事务跨 scope 反复提额/降额并回滚 savepoint；退休目标保留合格 applied，另一目标 floor 保护；空闲池反复观察已锁存故障 | 位掩码准确且失败不留任一维度/作用域预留；活跃容量失败不尝试删证明；仅目标失败遵守显式目标策略，无显式行才继承 DB 的 overflow 与 `minimum_retention`；双作用域同时终态不足时必须双方均允许淘汰，不绕过任一失败的 backpressure/fail-open；仅目标满足而库级终态仍不足（`[4,0]`）时才跨目标有界回收；未成功准入的试探淘汰整体回滚，最终 fail-open 提交仍完整保留证明/删除账本/清理计数；只有全部仍失败作用域允许 fail-open 才省略，否则 53000；提交每槽只发布最终存活限额；DB 90% sweep 包含退休历史并保护 floor；反复池维护不再次失效 DNS（对应 F-32–F-34、F-36–F-37） | 010_admission_policy.sql：维度、策略组合/继承、回滚、退休水位与权限（含 `[4,4]` 双向混合策略与一致退化、无跨目标空转、近期证明继承零 floor，以及显式行保留已复制的 overflow/floor；删除触发器的非事务序列可观察被回滚的无效删除尝试；F-37 按实际接口断言 `_quota_usage` 的 `active_rows`、公开 `pending` 与 `limits.quota.active_rows`，区分当前用量和配置上限）；review_admission.py：真实 DELETE gate + 并发容量变化、最终限额提交；native.rs：生产 CAS/发布 helper 与真实 Manager.connect 的 retained-error/DNS 代次断言；分别按前置条件执行 |

### R23 隔离、回执与批处理（F-39–F-42）

- 双目标同时工作，B 的投影持续占用 PG 线程 100 ms。记录 A 的 Redis 回复到达、PG ACK 提交和客户端确认，按 B05 的速率和延迟预算判定。B 也须持续取得进展。如果使用辅助 PG worker，覆盖 slot 耗尽、在途暂停与停止，检查 fencing、投影角色和超时。
- 让 64 个会话等待分属多个目标的精确票，包含同一组里乱序提交和有序号空洞的票。在注册前后、重查与挂起之间提交 ACK。记录通知和查询次数。只有可能受该变更影响的 waiter 需被唤醒，普通入队、空清理和回滚不应引发全组重查。分别验证 applied、dead、retired、淘汰或到期后的 unknown、控制封印、取消释放槽及读权限。整分区删除可按目标通知。初始无分区、等待中提交或回滚 ATTACH、DROP 后再建分区均须核对可见状态，迁移中的票不得误报 unknown。
- 在同一批混合成功、noop、错误、已变更的 `dirty_gen` 及过期 epoch。通过精确票、终态原因、队列和配额账本断言正确性。对 500 ms 持事务的并发写入采集语句耗时和锁等待，覆盖 projector 激活、授权策略替换、savepoint 回滚与 R24。
- 用 `tableoid` 定位实际存有 100 万条保留证明的 UTC 日分区。在同一分区以固定的正午为截止点，先测零条到期，再加入 applied/retired 各 100 条，最后把到期 applied 增到 100,100 条。两种状态各取至多 500 条。断言选择计划实际访问该分区，核对删除量 0、200、600，记录行数、buffer、排序和 WAL。用 `--benchmark-retention-profile` 运行这组大表探测。回滚探测写入后，按选定的保留期测量父表裁剪和预置积压的清理速率，每个负载阶段最多 5 秒。

### R24 退休及卸载时的并发准入（F-44）

使用一次性库，在 READ COMMITTED 下完成配额初始化，暂停并封印目标。管理会话在 REPEATABLE READ 下先读取两张空工作表以固定快照。让另一会话仅提交 `enqueue`，然后管理会话调用 `retire_target`。用 `mark_dirty` 替换 `enqueue` 重做，再覆盖 SERIALIZABLE。管理请求须安全失败；从第三个会话确认目标仍有 slot、精确票仍为 pending 或 dirty 行仍在，且恢复投递后能处理这项工作。

在已停止 sender、已移出 allowlist 且已封印的库中，以同样的时序分别尝试 `DROP EXTENSION` 和 `DROP SCHEMA redis_async CASCADE`。拒绝后扩展、工作与配额均应保留。再用 READ COMMITTED 和两个独立连接控制锁顺序：先入队时管理者须看到已提交工作并拒绝；管理者先独占并完成操作时，等待中的 writer 须失败或重新验证，不能返回成功却丢失工作。另测回滚的 writer、空库正常退休/卸载、已初始化配额的固定快照业务写入，以及允许保留工作的 R13 升级。

### R25 持续热点下的同目标公平性（F-45）

健康目标设 `batch_keys=1`、`max_inflight_batches=1`。在旧 dirty 键的投影送达 Redis、回复尚未交给 sender 时，提交同键更新和一个无物理键冲突的新键，然后释放回复。每次派发热点都重复更新。冷键分别使用精确票和 dirty 模式。旧 ACK 须保留新 generation。以冷键提交后的下一次选批为起点，在这个只有两个合格身份的夹具中，冷键应在两次成功派发内得到服务。按代理观察到的 Redis 成功投递计数，包括因代次过期而没有清除 dirty 行的投递。为夹具设总超时。热点持续时检查冷键的精确票或真实 Redis 值，停写后再检查热点收敛。

扩大到逐票和 dirty 各超过 256 行，包含持续刷新的靠前键和已到期的 retry，同时有新 pending 到达。执行前按初始合格身份数和调度策略给出有限的批次数上限，记录每个哨兵键的等待批数与用时。两个窗口之外的哨兵及到期重试都须在上限内获选。未到期 retry、被更早 revision 阻挡的键和仍在途的冲突键须继续等待。

R25 还应覆盖队列统计滞后的情况。在两种来源各只有一行时执行 `ANALYZE`，随后分别写入 8,192 个可投递身份。取一个 32 身份批次，核对本事务在两张表的元组读取增量少于完整扫描任一来源所需的行数。让一个尚未到期的旧 retry 从另一来源阻挡同键新 revision，再将旧行转为 dead 并验证新行可派发。[pgTAP 用例](../tests/tap/012_backlog_selection.sql)

## 性能测量 B01–B06

入口使用同一个私有 PG/双 Redis 生命周期，不允许外部连接：

```sh
uv run --script tests/integration.py --package target/package \
  --benchmark-case B01 --benchmark-seconds 60 --benchmark-rtt-ms 0.5 \
  --benchmark-writers 32 --benchmark-output /tmp/pgra-b01.json
```

结果写入任务产物。记录源码 SHA、运行前后源码校验和、实际加载的 payload 校验和、PG/Redis、硬件、原生或模拟执行、RTT、阶段时长和容量。使用独立、无扩展的 postmaster 作基线。长测延迟可用最多 65,536 项的均匀 reservoir，公布观察数、样本数、采样规则及重复窗口的波动。

每个目标使用同一窗口边界，分别报告计划到达、实际提交、窗口内完成、逾时或未发出的请求、起止积压，以及窗口后的提交与排空。固定速率负载的发起独立于确认采样；单列观察者等待、漏采和所有 `wait_outcomes`，包括成功后找不到终态时间戳的异常。客户端提交返回至确认、PG 终态行内的 `terminal_at` 至返回，以及 ACK 提交可见至返回分别计时。

| ID | 负载 | 必须观察 / 目标 |
| --- | --- | --- |
| B01 | 独立键、1 至 32 writers、0.5 ms 与 10 ms 全双工 RTT。分别测暂停投递时的准入、无 writer 时排空已知积压、端到端并发 | 在 0.5 ms 下持续完成 ≥2,000 个独立键/s。公布逐目标提交与完成速率、确认 p50/p95/p99、批填充率、选批/投影/Redis/ACK 各段用时、CPU 和 WAL/键。注入 RTT 须保留 pipeline 并发。 |
| B02 | 实际提交 10,000 次业务更新/s、100 个热键，目标 B 断网 30 秒后恢复并继续写入。按键分片或固定锁序，先校准无扩展吞吐 | dirty 基数 ≤100、零 `53000`。对 B 分别记录业务更新、Redis 执行和成功清除的 dirty 身份。记录恢复连接及首次成功时间、写入中的逐键进展、停写后最终收敛时间；核对所有 100 个值。供压不足须报告实际速率。 |
| B03 | 将 applied 保留期从 1 h 或 24 h 临时缩为 5 秒。在 A 按 500 票/s 写入时，使 10,000 张预置回执到期。在 B 先后投递两张精确票 | 真实 sender 清理后，较早的 B 回执为 `unknown`，较晚且仍在窗口内的为 `applied`。记录两张回执的实际年龄。按负载截止时的剩余预置积压计算清理速率，目标 ≥1,000 行/s，同时报告实际准入、行删除、整区 DROP 和提前淘汰。 |
| B04 | 100 writers，短事务与持有 500 ms 的事务。两组使用等价初始数据、相同业务 DML、匹配的实际到达速率，交替重复基线和扩展测量 | 额外 enqueue p99 <1 ms，零误拒容量、死锁和 ACK 超时。采集单次服务端语句及客户端耗时，预先约定配对方法并报告增量分布；保留两组各自的尾延迟及提交耗时。 |
| B05 | A 为 1 ms RTT，持续 200 票/s。在相同 A 负载下分别测 A-only、B 黑洞、B 投影用时 100 ms，阶段间使用独立键 | A 的确认 p99 ≤250 ms，相对各自 A-only 增加 ≤200 ms，且 A 能跟上到达。按目标报告提交、完成、积压与超时，记录 A 的 Redis 回复至 PG ACK 可见耗时。确认 B 的注入确实生效，单独收集 B 生产线程错误。保留足够独立样本和重复窗口以判定 p99。 |
| B06 | 64 个等待者，200 tx/s；latch 与 10 ms 轮询从等价的洁净库开始，交替顺序，在注册就绪并恢复投递后开启计时 | 真正从 ACK 提交可见至 waiter 返回的额外延迟 p99 <5 ms，匹配完成量时 PG CPU 低于轮询。按精确票关联同一时钟上的提交后标记或给出可见性时刻的上下界和计时误差。两条路径使用相同的返回边界，记录占用、查询/唤醒数与每次完成等待的 CPU，并区分注册前已完成的票。 |

可用 `--benchmark-writers` 和 `--benchmark-offered-rate` 校准 B02、B03 的供压。报告中保留验收目标、完整窗口的计划到达数、实际尝试数和提交数。B02 的速率单位为业务行更新/s，B03 为票/s。B04 按写入者和计划到达序号配对，按完整样本评定 `<1 ms` 预算。另列双方均为连接首次调用、均为复用连接及两边状态不同的配对，以便定位启动开销。

B03 在 writer 开始运行后使已知积压到期。保存开放清理的时间范围、累计删除计数的采样时刻和每 20 ms 的业务提交数，以核对积压仍在清理期间的实际准入。开启 `--benchmark-retention-profile` 后，另向测试库加入 40,000 条已到期的 applied 证明。在该阶段按事务归并删除账本的增量，记录每个有行删除的后台事务的行数、事务开始至提交记录的时长，以及相邻两次开始的间隔。吞吐预算取此前未安装观测触发器的独立阶段。B04 在基线与扩展库以相同频率采样执行中及持有事务的 writer，记录等待事件、未获准的锁，以及 target、projector、policy、projector_version 上已获准的锁。用语句配对耗时和 SLRU 增量追查竞争，单次采样中的持锁关系不足以归因。

B03 在缩短保留期前、负载截止时和排空后分别清点原始积压，记录数据库取样时间。扩展剖析还按 1 h 或 24 h 策略预置 100,200 张过期回执，记录各观测点之间新到期和已清理的回执。吞吐与遗留积压取负载截止时的读数。

pgTAP 对 1 h 和 24 h 各执行一次截止点测试。在同一条 SQL 语句内，以语句时间减去配置的保留期为截止点。早 1 微秒和正好到点的回执清理后均应为 `unknown`，晚 1 微秒的仍为 `applied`。B03 的 5 秒模拟使用数据库时钟和后台清理，无需手动调用 `_clean()`。结果记录配置、请求与实际负载时长。小时级容量按写入速率和保留期估算。

B05 交换 A-only 与故障阶段的先后顺序。每秒采样约 50 张票，在 250 ms 预算内可同时有 13 张票在等。配置 32 个观察者，报告启动延迟、漏采及各目标的起止积压。用同一虚拟机时钟单独记录写入客户端收到 COMMIT 到 ACK 事务提交记录的间隔。提交记录是 ACK 可见时刻的下界，可能早于客户端收到 COMMIT。B06 的客户端返回预算包括传输和客户端调度。对观察开始后才提交的 ACK，另记提交记录时间至服务端确认查询返回前取时的间隔。

其他参数包括 `--benchmark-rtt-ms`、`--benchmark-retention-hours`、`--benchmark-isolation`、`--benchmark-hold-ms`、`--benchmark-healthy-rtt-ms`、`--benchmark-execution-mode` 和 `--benchmark-wait-mode`。`PGRA_BENCH_DATA_DIR` 可为扩展库及独立基线库指定同一磁盘，各自的数据目录随测试清理。默认执行无扩展基线，使用 `--benchmark-no-baseline` 时须标记缺失的对照。
