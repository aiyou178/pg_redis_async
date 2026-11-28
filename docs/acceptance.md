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
uv run --script tests/integration.py --package target/package --sql-only

# 双 Redis、并发连接与进程故障
uv run --script tests/integration.py --package target/deb-payload --redis-image redis:8.12.0-alpine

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
| A14 | 可清脚本缓存、限制命令/模块；可修复 poison 投影 | 清 SCRIPT cache、禁用模块/命令、制造 WRONGTYPE/投影异常 | NOSCRIPT 受控重载；确定错误按身份到 dead，无错误 ack；健康身份/目标继续；修复并只重放指定目标票 |
| A15 | 原入队连接和同库同登录的另一池连接 | 收集票后 COMMIT，将连接还池，用同数据库另一池连接等待 | 精确 A/B 票可查；无连接局部依赖。空数组/非法票参数报错；同事务等待、RR/Serializable 明确拒绝 |
| A16 | 各回执状态可构造；有独立取消连接和可控唤醒 | 覆盖 pending、dead、retired、`unknown(reason=not_found)`（包括终态已被清理的票）；wait 超时/取消及丢唤醒 | 只有全 applied 成功；terminal 与 timeout 可区分；单快照联合查表可见后续 ack；取消不撤销业务，unknown 不伪装成功 |
| A17 | B 曾获准写入；A 健康；B 可暂时断网 | 暂停 B 提交后立即检查，再等具体 generation quiescent；继续向 A/B 入队 | 暂停后不取新 B batch；返回 quiescent 前允许已有 in-flight，之后旧 B 会话无有效写；A 继续，B 行保留，resume 无新业务写即可恢复 |
| A18 | A/B 使用不同安全引用；可原子替换 B 凭据及 CA | 仅轮换 B 凭据/CA，注入旧引用失效、reload 失败 | 仅 B 重连，A 不断；失败不降级认证/TLS、不改 endpoint；未知 batch 重新投影；日志无秘密 |
| A19 | B 有各状态工作；可创建新身份 C | B 存在 pending/dead/applied 时尝试改 host；改用新名 C 并消费者回填 | 原地重定向被拒；旧票仍属 B，C 新票与旧票分离。退休要显式处理存量；名称不复用 |
| A20 | 测试专用进程；可在投影、发送、回复和 ack 边界暂停 | kill sender：投影后、socket 写后、回复后、PG ack 提交前/后；restart PostgreSQL；触发错误路径析构 | 未确认行留在 `outbox_active` 无需恢复处理租约即可重试；已 applied 不伪回退；无新业务写也恢复；唯一 sender/旧会话隔离成立，且无 `Drop` 二次 panic abort |
| A21 | 多个允许库；worker slot 可受控耗尽；持久 stop 已提交 | launcher 重启/slots 满、数据库 stop 后全 PG 重启、数据库掉线 | allowlist 自主发现但尊重持久 stopped；不重复活动 sender；显式 start 后恢复，无永久 processing；发现失败可观测 |
| A22 | 物理备库；可确认 WAL replay LSN；可隔离并停止旧主 | PG recovery/standby 启动；先隔离旧主再提升；对照不隔离旧主的禁止场景 | recovery 无 Redis 写；提升后仅新主发；运行手册要求隔离证据，不能宣称扩展自动防双主。异步复制缺失事务后触发重建流程 |
| A23 | 独占 Redis 键空间及可恢复的 PG/Redis 测试备份 | Redis 重启/清空、PG 恢复旧备份，各有 applied 历史票 | 历史 applied 不冒充当前完整缓存；用新票回填并处理孤儿。旧备份客户端票作废；无全库 FLUSHDB |
| A24 | 多并发 DML 连接；小行/字节配额；B 可长期离线 | 多并发入队（含 `enqueue_batch`）达到目标/DB 硬配额，含 savepoint rollback；B 长期离线 | 配额并发安全且无单行锁串行瓶颈；超限 DML 整体失败，双目标无半提交；不静默丢 pending/dead；健康目标共享容量风险可观测 |
| A25 | 不同终态时间；pending/retry/dead 与长等待并存 | 人工推进清理期限，构造长等待、dead 和未到期票，持续触发 `receipt_terminal` 清理 | 保留窗口兑现；只清到期终态，dead/pending/retry 不清；清理后仅更新时间型观测边界，旧票统一返回 `unknown(reason=not_found)`；清理有界且无额外墓碑表膨胀 |
| A26 | app、stranger、receipt-reader、monitor、sender 角色分离 | 普通角色尝试任意 enqueue/目标/脚本、原表 DML、跨主体票查询；`pg_monitor` 查 `stats` 与原表；RLS 与 definer 搜索路径攻击 | 最小授权生效；监控角色仅可查 `stats` 不可见 `logical_key`；无秘密泄漏；`SECURITY DEFINER` 触发器以 `session_user` 归属并允许跨池等待 |
| A27 | 消费者自建触发器及版本化投影；可并发分页回填 | 消费者自管触发器/投影函数与 logical-key 生命周期，订阅或版本变更期间并发回填，计划超限 | 扩展不猜业务规则；消费者为每个显式目标和需要失效的 key 产生精确票；超限明确失败不截断；回填完成与已应用是两个判据 |
| A28 | 测试库开启 max_prepared_transactions | 入队后尝试 PREPARE TRANSACTION；再回滚并恢复正常 DML | V1 明确拒绝，不出现未提交发送或无法回收控制状态；后续事务可正常工作 |
| A29 | 存在活跃 sender/未终结工作；可安全销毁一次性库 | 卸载/升级前检查存量与投影版本；销毁测试库并重新启动 launcher | 未终结工作/活跃连接时禁止危险卸载；停、隔离、移除发现后可安全 drop，不自动重连旧测试目标 |
| A30 | 并发查票连接；密集 ack；可逻辑恢复到新库 | 高并发 ack 迁移 `outbox_active -> receipt_terminal` 时持续执行 `receipt_status`/`wait_synced`；另测 `pg_dump` 逻辑恢复到新库 | 单快照查票全程零假 `unknown`；逻辑恢复的新库默认 inert、不自动向旧目标发送，也不带入旧库有效回执 |
| A31 | 独占 A/B；可用 CLIENT LIST/KILL；min=0 和多连接池 | min/max 配置、相同值、NULL/负值/越界、savepoint rollback、仅 B 缩容、杀死连接；用 CLIENT LIST 观察实际连接 ID；设置 min=0，停止所有 enqueue，等待 60 秒空闲窗口及 5 秒检查周期后再入队 | min/max 生效且有界、健康连接复用、B 旧连接关闭而 A epoch 不变；min=0 可按需连接；修复不突破上限；多连接下丢回复/迟到写入仍 fencing；无新写入时池仍回收超出 min 的空闲连接，重新入队可按需补连且不安装旧 epoch |
| A32 | 管理员/普通角色；终态及活跃状态；可逻辑 dump/restore | 设置/回滚保留窗口，终态跨过独立窗口，缩短/延长、逻辑 dump/restore；覆盖零值、负值、NULL、无限值、日历月/年和清理 batch 边界 | applied/retired 独立过期，清理后 unknown，不删 pending/retry/dead；预算准确；配置恢复但 sender 惰性；无限/日历月及非正值拒绝；普通角色不可修改；回滚恢复旧配置；每种终态每轮最多清理 100 行；增长窗口不能恢复已删除证明 |
| A33 | 匹配 major/CPU 的 0.0.1 与 0.0.2 包；allowlist 为空或已安全移除 | 私有安装先启动 0.0.1，明确退休积压并保留回执/配额，停止后换 0.0.2 库并执行 SQL 升级 | 版本匹配、目标/终态回执/授权/配额保留；旧目标默认池 1/1；新管理 API 非 PUBLIC；不自动恢复投递 |

## 构建、打包与升级用例

| ID | 前置条件 | 操作步骤 | 预期结果 |
| --- | --- | --- | --- |
| P01 | 锁定工具链与依赖；十个 major/架构组合 | 各自执行 release 构建、Clippy、格式和脚本静态检查；生成 target bundle，再从 bundle 组包 | 库与 PG major/CPU 匹配；构建不改锁文件；bundle 可独立用于组包 |
| P02 | pgrx 暂存产物与打包脚本 | 生成 DEB、tar.gz、BUILD.json、SHA256SUMS；解包并核对路径和内容 | 文件名与清单版本一致；库/SQL/control 与暂存内容一致；包含适用升级 SQL；发布包不含图片或 LFS pointer |
| P03 | 匹配与不匹配的 PG major/minor、CPU 测试环境 | 先校验 checksum，再执行归档安装器；分别使用过低 minor、错误 major 和错误 CPU | 匹配环境正确安装；不匹配环境在写文件前拒绝；不向宿主现有 PG 安装文件 |
| P04 | Cargo.toml、Cargo.lock 与版本标签 | 校验一致标签；再尝试不匹配标签 | 一致时允许构建；不匹配时发布流程在构建/上传前失败 |
| P05 | 0.0.1 私有安装，已安全停止且工作已处理或明确退休 | 停机替换动态库；重启；执行 0.0.1→0.0.2 SQL 升级；再检查权限和配置 | 目标身份、终态回执、策略、配额保留；池默认 1/1；新接口非 PUBLIC；不会自动恢复投递；新库与新 SQL 版本一致 |
| P06 | CI 提取后的 DEB，真实 A/B 服务 | 以该 DEB payload 执行 SQL 与真实服务用例，再生成发布附件 | 验收加载的是待交付库；附件 checksum、构建清单和 payload 对应；不能用另一产物的结果替代 |

## 性能与容量要求

分别覆盖无扩展基线、单目标、双健康目标、B 故障、B 恢复、大死信队列、持续清理及多库 slot 竞争。负载应包含不同键、热键、多个投影版本和大小边界。

需要测量业务 enqueue/提交额外耗时，逐目标 commit-to-ack 的 p50/p95/p99，健康目标及跨库最长调度等待，积压增长/恢复吞吐、连接数量、WAL、索引、bloat、autovacuum 和磁盘占用。测量前声明容量和健康预算；实现的 batch/deadline 限值不构成吞吐或生产延迟承诺。

## 自动化入口与交付要求

| 范围 | 入口 | 使用边界 |
| --- | --- | --- |
| 注册、权限、事务/savepoint、精确回执、容量、控制 token、池配置与 retention | [tests/tap](../tests/tap) | 用 pgTAP 断言 SQL 契约；不能代替真实投递 |
| 双目标投递、乱序提交、断网/回复丢失、恢复 | [integration.py](../tests/integration.py)、[proxy.py](../tests/proxy.py) | 真实 Redis；读取两端结果 |
| 身份、RLS、版本与服务替换 | [boundaries.py](../tests/boundaries.py)、[identities.py](../tests/identities.py) | 真实 sender 身份及独立连接 |
| 连接池与空闲维护 | [pooling.py](../tests/pooling.py) | 用真实连接 ID 观察复用、缩容、回收、补连和上限 |
| 配额并发、崩溃、逻辑恢复、主备 | [cases.py](../tests/cases.py)、[topology.py](../tests/topology.py) | 进程级故障与旧主隔离；无生产连接 |
| 离线升级 | [upgrade.py](../tests/upgrade.py)、[upgrade.sql](../tests/upgrade.sql) | 停机换库后通过 pgTAP 检查升级状态 |
| 安装器兼容性 | [test_packaging.py](../tests/test_packaging.py) | 覆盖版本、major、CPU 拒绝行为 |

执行产生的结果保留在 CI/任务产物中，关联源码提交、PG/Redis/工具链版本、构建参数及 payload 校验和；每项标注通过、失败、未执行或分支未覆盖，并附故障点、SQL/两端 Redis 观察与清理信息。这里的入口映射只帮助定位自动化，不表示 A01–A33 或 P01–P06 已实现、已执行或通过。发布评审逐项对照要求处理未覆盖分支，不把历史版本结果外推到当前版本。
