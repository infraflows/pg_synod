# pg_synod 设计

pg_synod 是一个 PostgreSQL 扩展，目标与 MySQL Group Replication（MGR）的单主模式相当：在 PG 内部实现多节点高可用集群，取代 Patroni + etcd。一期只支持单主多读。

> 命名：Synod 是 Lamport 在 Paxos 原始论文《The Part-Time Parliament》中给共识协议起的名字。

## 1. 基调

| 维度 | MySQL MGR | pg_synod |
|---|---|---|
| 成员与元数据共识 | XCom（Paxos） | 内嵌 Raft（openraft） |
| 数据复制 | Paxos 广播写集 | PG 原生物理流复制，数据路径零额外开销 |
| 提交持久性 | 多数派 Paxos 确认 | `synchronous_standby_names = 'ANY k (...)'`，k 自动维护 |
| 主节点选举 | 按 weight/版本/uuid 确定性选主 | 冻结 → 收集 → 选主 → 提升，只选 WAL 最新者 |
| 防脑裂 | 少数派无法提交 | 少数派凑不齐 k 个确认，写入卡住；另有租约自我隔离 |

不做 MGR 那样逐事务的共识与冲突认证；多主需要另立方案。

## 2. 已确定的决策

| 决策 | 结论 |
|---|---|
| 主库重启后的行为 | 一律以备库身份启动，重新选主，因此必然切换 timeline |
| 降级、rewind 与重建 | 依赖 systemd：`ExecStartPre = synod preflight` |
| 最低 PG 版本 | PG15 |
| 共识库 | openraft |

## 3. 架构

```
┌──────────────────────── 每个 PG 节点 ────────────────────────┐
│ postmaster                                                    │
│  ├─ pg_synod 进程 ── SQL API (synod.*) ── 读共享内存 ──┐      │
│  ├─ wal_sender / wal_receiver  (原生流复制，数据面)    │      │
│  └─ pg_synod bgworker                                  ▼      │
│      ├─ 主线程（唯一可调 PG API 的线程）       [共享内存状态]  │
│      │    Controller：promote / 改 conf / 建 slot             │
│      │    WaitLatch 循环 ← channel ← tokio                    │
│      └─ tokio 线程池（禁止调用任何 pg_sys）                   │
│           ├─ openraft 节点（元数据共识）                      │
│           ├─ tonic gRPC + mTLS（组通信端口）                  │
│           └─ HTTP 健康端点 (/primary /replica /health)        │
│                                                               │
│ $PGDATA/pg_synod/                                             │
│   raft/          Raft log 与快照（独立文件，不放 PG 表）      │
│   managed.conf   由控制器独占维护，被 include_if_exists 引用  │
│   needs_rewind   标记文件，交给 preflight 处理                │
└───────────────────────────────────────────────────────────────┘
       ▲ systemd ExecStartPre = synod preflight（无状态执行器：rewind）；新成员由 synod clone 创建
```

要点：

1. **元数据不放 PG 表。** 备库只读，表数据还会被物理复制覆盖。
2. **PG 主库与 Raft leader 解耦。** Raft leader 负责故障转移决策，把“谁是主库”写入 Raft log；平时通过 leader transfer 让两者落在同一节点。
3. **参数由控制器独占。** `primary_conninfo`、`primary_slot_name`、`synchronous_standby_names`（开启逻辑槽故障转移时还有 `sync_replication_slots`、`hot_standby_feedback`、`synchronized_standby_slots`）都支持 reload。控制器原子重写 `managed.conf` 后发 SIGHUP。
4. **安全启动。** `_PG_init` 先于 startup 进程读取 `standby.signal`，扩展在此确保该文件存在。

## 4. 核心算法（`crates/cluster`）

### 4.1 同步配置与覆盖条件

- 同步候选集合 S 为除主库外的全部 Voter，|S| = s。
- 默认 `k = max(1, ⌊s/2⌋)`；s = 0 时 k = 0（纯异步）。
- 已提交数据至少落在 k 个 S 成员上，所以只要收到 S 中 **|S| − k + 1** 个节点的报告，必有一个持有全部已提交数据（覆盖条件）。
- k = 0 时只能等旧主库回来报告。

**配置切换。** 主库 reload 之前仍按旧配置提交。所以新配置生效后，主库要观察到新 S 中 k 个备库的 flush LSN 越过“生效时刻的本地 flush LSN”，才提交 `ConfirmSync`。在此之前，故障转移必须同时满足新旧所有配置的覆盖条件。仿真测试证明了这一步不能省：去掉它会丢数据。

### 4.2 故障转移

```
① 检测：leader 发现主库心跳超过 failover_timeout（≥ 租约 + 时钟漂移余量）
② BeginFailover{term}：所有数据节点冻结（清空 primary_conninfo，停 wal_receiver）
③ ReportFrozen：各节点上报 (timeline, flush_lsn)
④ decide()：满足覆盖条件后，在可能持有已提交数据的节点中取 (timeline, lsn) 最大者；
   并列时依次比较：切换目标优先、zone 优先级高者优先（第 8 节“多机房 zone 优先级”）、非旧主库优先、weight 高者优先、node id 小者优先。zone 只在 WAL 同样最新的成员之间比较，永远不会为了 zone 放弃 WAL。
   leader 在所有存活的数据节点都上报、或宽限期（默认 1 s）过后提交 Elect
⑤ Elect：胜者先建好其他成员的复制槽并写入同步配置，等 replay 追平，再 pg_promote
⑥ Promoted：携带胜者时间线 history 文件中的完整链；其他节点改为跟随新主库；
   分叉节点写 needs_rewind 后关机，交给 preflight
   （PG15 上，胜者在新时间线上完成一次检查点之后才提交 Promoted，见下文）
```

**PG15 的回卷源。** PG15 的 pg_rewind 只用源库控制文件里最新检查点的时间线来判断源库所在的时间线。提升后触发的检查点是平滑执行的，可能要好几秒。在它完成之前从新主库回卷，pg_rewind 会算错分叉点，把最小恢复点写在旧时间线上，回卷出的数据目录永远无法启动。PG16 起，pg_rewind 同时参考最小恢复点的时间线，不再有这个问题。成员只有在 `Promoted` 提交、过渡结束之后才会判断自己是否分叉。所以在 PG15 上，胜者提升后先请求一次立即检查点，等控制文件里的检查点时间线追上新时间线，再提交 `Promoted`。这个问题是故障注入测试（nemesis）在 PG15 上发现的。

冻结步骤不能省：如果只有 Raft 端口被隔离、复制端口仍通，旧主库还能拿到确认，就会脑裂。

`Elect` 在 `ClusterState::apply` 中会用 `decide()` 重新校验，过期 leader 的错误提议会被拒绝。

### 4.3 计划内切换

`BeginSwitchover` 进入 Draining 阶段：旧主库终止会话后关机（wal_sender 会先把剩余 WAL 发完），重启后以备库身份上报，随后进入 Collecting。旧主库的报告本身就满足覆盖条件；目标节点追平时优先当选，否则退回到常规选主。

### 4.4 卡住时的接替

Promoting 阶段的胜者宕机，或切换时旧主库迟迟不降级，都可以用新的 `BeginFailover`（term + 1）接替。

### 4.5 WAL 位置的比较规则

比较 (时间线, LSN) 的正确性，与 Raft 比较 (最后条目任期, 索引) 同理，依赖两个前提：

- 上报的时间线必须是**最后一条已 flush 记录所在的时间线**（备库即 `received_tli`），不能取已下载的最新时间线历史；
- 客户端的提交都发生在 promote 之后，LSN 必然大于时间线切换点，相当于 Raft 只提交本任期的条目。

**分叉判定。** 集群状态保存当前主库时间线的完整链（来自胜者的 history 文件）。从当前时间线沿链回溯，得到每条祖先时间线的终点；节点停在祖先时间线上且不超过终点，就能直接跟随，否则需要 rewind。仿真在每一步都核对：判定结果与“节点 WAL 是否为主库 WAL 的前缀”完全一致。

**未被记录的 promote。** 胜者可能 promote 并开始服务（被跟随、产生提交）后，在 `Promoted` 提交前失败，于是：

- 上报的时间线可以比记录的时间线新，这类报告必须接受；
- 接替 Promoting 阶段时，被替换的是上一轮胜者，覆盖条件的“旧主库报告”捷径只对它成立；
- 胜者重启（安全启动）后若仍是胜者，会再次 promote，它上报的历史可以包含自己中途产生的时间线。

**配置是否生效。** 只有 managed.conf 的磁盘内容和当前生效值都等于期望值时，才算生效。否则一份写入后尚未 reload 的旧配置，可能在新配置被“确认”之后才生效。

### 4.6 确定性仿真（`crates/cluster/tests/sim.rs`）

数据面用简化模型代替（WAL 是条目序列），控制面直接调用真实的状态机、`decide()` 和主库控制器。仿真随机注入以下事件，并检查已确认的提交永不丢失：写入、复制、备库宕机与重启、Voter/Learner 角色切换、同步配置的 reload 延迟、主库崩溃或被网络隔离后继续写本地 WAL、计划内切换。

仿真还注入“胜者 promote 后、`Promoted` 提交前失败并由新任期接替”的故障，并在每一步核对分叉判定。

当前结果：2000 个种子、5.76 万次主库更替（其中 1.76 万次切换、7851 次未被记录的 promote），无一丢失，分叉判定全部正确。另有两组注入缺陷的对照，用来证明仿真确实能发现丢数据：

| 注入的缺陷 | 丢失已确认提交的种子数 |
|---|---|
| 同步配置一变就确认，不等新仲裁追上切换点 | 约 1700 / 2000 |
| 第一个响应的节点直接当选，不检查覆盖条件 | 约 800 / 2000 |

## 5. 读一致性

| MGR 级别 | 实现 |
|---|---|
| EVENTUAL | 默认（`synod.read_consistency = eventual`）：备库返回已回放的数据 |
| BEFORE_ON_PRIMARY_FAILOVER | promote 前必须追平 replay，天然满足 |
| BEFORE | `synod.read_consistency = before`：备库上的语句先取主库的提交位置，等本地 replay 追上后再取快照 |
| AFTER | 会话级 `synchronous_commit = remote_apply` |
| 读己之写 | 主库上 `synod.last_commit_lsn()`，备库上 `synod.wait_for_lsn(lsn[, timeout_ms])` |

**提交位置。** 主库在共享内存里维护一个提交位置：每个写过 WAL 的事务在提交回调（`XACT_EVENT_COMMIT`，此时提交已同步复制、已可见，客户端还没收到确认）里把它推到自己提交记录的末尾；pg_synod 进程每个周期再把它推到 flush 位置，这覆盖了 COMMIT PREPARED（最多晚一个周期）和刚提升的新主库。`NodeService.GetCommitPosition` 只在本节点是主库、持有租约、且没有进行中的主库更替时回答；其他成员把请求转发给主库，只转发一跳。被隔离的旧主库没有租约，不会给出过时的下界。

**BEFORE。** `ExecutorStart_hook` 只作用于客户端会话、恢复中、非 `EXPLAIN`、READ COMMITTED 的语句，每条客户端语句只等一次（其中的嵌套查询不再等）。会话进程通过本机组通信端口取主库提交位置（连接在会话内复用），然后等本地 replay 追上；等完后把语句的快照（以及与之相同的活动快照）换成新快照，因为原快照取于等待之前。主库暂时不可达（例如故障转移中）时持续重试，超过 `synod.read_wait_timeout`（默认 10 s）报错，SQLSTATE 57014。REPEATABLE READ 的快照由事务第一条语句确定，hook 不处理；需要时在 `BEGIN` 之前执行 `SELECT synod.wait_for_primary()`。

**读己之写。** 写入后在同一会话取 `synod.last_commit_lsn()`（本会话最近一次写事务提交记录的末尾），交给备库上的 `synod.wait_for_lsn(lsn, timeout_ms)`：返回 true 表示已回放到该位置，超时返回 false；在主库上直接返回 true。

实测（两个 PG18 数据节点 + witness，全程 mTLS；pg2 用 `recovery_min_apply_delay = 2s` 制造回放延迟）：

| 场景 | 结果 |
|---|---|
| eventual | 读到旧数据 |
| before | 约 2 s 后读到最新提交；预备语句（缓存计划）同样生效 |
| before，超时 300 ms | 报错 “canceling statement due to read consistency timeout” |
| `wait_for_lsn(lsn, 100)` / 默认超时 | false / true，并读到该提交 |
| `wait_for_primary()` 后开 REPEATABLE READ | 读到最新提交 |
| 主库宕机期间 before 读 | 超时报错；新主库提升后恢复 |
| 无延迟时开销 | 每条语句约 0.5 ms（同机两跳 gRPC） |

## 6. 已知风险

1. **取消同步等待的漏洞**：被取消的同步等待会让事务变成“本地已提交”，扩展无法拦截。缓解：隔离时立即终止会话，回收应用账号的 cancel 权限。
2. **主库重启必然切换 timeline**（已接受）。
3. **少数派时写入卡住**，行为与 MGR 一致；`synod.force_quorum` 作为人工兜底。
4. **备库需要的 WAL 被回收**（promote 后补建物理槽之前，或超过 `max_slot_wal_keep_size`）：已自动处理。失效的槽会被重建，备库超过 `synod.reclone_after` 仍无法流复制就自动重新 clone（第 8 节“自动重新入组”）。重建期间需要再占一份数据目录大小的磁盘空间。
5. **两个数据节点时故障转移后写入阻塞**：两个数据节点的默认 k = 1，新主库唯一的同步备库就是刚宕机的旧主库，旧主库回来之前写入会一直等待。这是 RPO = 0 的代价（与 MGR 失去多数派时阻塞写入一致）。可以改用宽松同步模式（第 8 节）：没有备库可用时降级为异步，以可能丢失降级期间的提交为代价换取可写。
6. **BEFORE 读依赖主库可达**：故障转移期间 BEFORE 读会等待并在超时后报错，这与 MGR 的 BEFORE 一致。
7. **故障转移槽让逻辑消费者跟随同步复制**：已连接的同步备库不足 k 个时，逻辑 walsender 和提交一样等待。
8. **流控在提交之后、释放锁之前睡眠**：与之冲突的事务会多等这段时间，上限是 `synod.flow_control_max_delay`。

## 7. 工程结构与约定

```
proto/              protobuf 定义（buf v2 模块，lint 使用 STANDARD）
  raft/v1/          openraft 节点间通信（payload 为 postcard 编码）
  synod/v1/         管理接口 AdminService、节点控制面 NodeService、公共类型
  buf.gen.yaml      neoeinstein-prost / neoeinstein-tonic 远程插件
crates/
  cluster/          纯 Rust、不依赖 PG：状态机、选主、控制器、租约；确定性仿真测试
  consensus/        Raft 节点：openraft + redb 存储 + tonic 传输，复制 cluster 状态机，见第 9 节
  protocol/         由 `make proto` 生成的 prost/tonic 代码，外加与 cluster 类型的转换
  pg_synod/         pgrx 扩展（包名须与扩展名一致），见第 8 节
bin/
  synod/         命令行：preflight、clone、status、conninfo、witness
```

约定：

- `crates/` 下目录名即包名，不加 `synod-` 前缀。核心库不能叫 `core`（与 Rust 内置 crate 冲突），因此命名为 `cluster`。
- proto 放在仓库根目录，用 buf 生成代码到 `crates/protocol/src`，生成文件不手改；改 proto 后执行 `make proto`。
- 命令行工具放在根目录 `bin/` 下，各自声明 `[[bin]]`。
- 文档中的进程统一写作 **pg_synod 进程**、**wal_sender**、**wal_receiver**。
- 成员名限定为 `[a-z][a-z0-9_]{0,49}`，同时用作 `application_name` 和 `synchronous_standby_names` 中的名字，无需转义。复制槽按节点 ID 命名为 `synod_pg_<id>`，成员改名不影响它。
- 代码注释（含 proto 与 Cargo.toml）、日志和错误信息一律用英文；docs/ 下的设计文档用中文。

## 8. pg_synod 扩展（`crates/pg_synod`）

基于 pgrx 0.19.5：它是 MSRV 与项目工具链 Rust 1.96 一致的最新版本。`cargo-pgrx` 必须装同一版本，并用 `cargo pgrx init` 初始化要编译的 PG 版本。

| 模块 | 内容 |
|---|---|
| `lib.rs` | `_PG_init`：要求通过 `shared_preload_libraries` 加载，注册设置、保留 `synod` 前缀、申请共享内存、安装隔离 hook、注册后台进程、执行安全启动 |
| `guc.rs` | `synod.node_id`、`synod.node_name`、`synod.group_name`、`synod.local_address`、`synod.replication_conninfo`、`synod.seeds`、`synod.database`、`synod.tick_interval`、`synod.lease_time`、`synod.failover_timeout`、`synod.member_weight`、`synod.zone`；`synod.http_address`、`synod.http_cert_file`、`synod.http_key_file`、`synod.http_allow`；`synod.tls_ca_file`、`synod.tls_cert_file`、`synod.tls_key_file`；`synod.auth_secret_file`、`synod.allow_insecure`；`synod.read_consistency`、`synod.read_wait_timeout`；`synod.failover_slots`；`synod.flow_control_lag`、`synod.flow_control_max_delay`；`synod.auto_reclone`、`synod.reclone_after`、`synod.clone_command`；`synod.archive_stall_timeout`；`synod.callback`、`synod.callback_timeout` |
| `worker.rs` | pg_synod 后台进程：在 ConsistentState 启动（备库上也运行），连接 `synod.database` 以执行 SQL；设置了 `synod.node_id` 时在 tokio 运行时上运行 Raft 节点（运行时线程屏蔽全部信号，不调用 PG），每个周期跑一次控制器循环 |
| `control.rs` | 控制器循环：组装 `LocalObservation`，调用 `cluster::Controller`，执行动作（写 managed.conf 并 reload、promote、写任期标记、维护复制槽、隔离、关机、请求 rewind、提议命令）；managed.conf 写入后迟迟不生效时说明原因 |
| `spi.rs` | 后台进程执行的 SQL。全部走只读 SPI：可写路径会分配事务 ID，在备库上直接报错，在主库上会让每个周期都产生一条提交并等待同步备库 |
| `fence.rs` | 共享内存中的隔离标志与 `ClientAuthentication_hook`：隔离后拒绝一切新连接，直到重启 |
| `files.rs` | `pg_synod/member`（入组标记，开启安全启动）、`pg_synod/needs_rewind`（rewind 请求）、解析时间线 history 文件 |
| `observe.rs` | 直接读共享内存：是否在恢复、flush/replay LSN、wal_receiver 是否在流复制 |
| `read.rs` | 读一致性：共享内存中的提交位置、提交回调、`ExecutorStart_hook`、`synod.last_commit_lsn()`、`synod.wait_for_lsn()`、`synod.wait_for_primary()`，见第 5 节 |
| `flow.rs` | 流控：共享内存中的提交延迟，写事务提交时按它睡眠 |
| `callback.rs` | 用户回调：角色变化时按顺序运行 `synod.callback` 脚本，见“回调与 VIP” |
| `api.rs` / `admin.rs` | `synod.version()`、`synod.local_status()`；`synod.bootstrap(upstream, upstream_slot)`、`join(seed, role)`、`remove_member(id)`、`set_role(id, role)`、`set_weight(id, weight)`、`set_sync_mode(mode)`、`pause()`、`resume()`、`restart(pending_only)`、`cancel_restart()`、`set_upstream(conninfo, slot)`、`promote_cluster()`、`add_external_slot(name)`、`drop_external_slot(name)`、`external_slots()`、`switchover(target)`、`set_setting(name, value)`、`settings()`、`set_zone(id, zone)`、`set_zone_priority(zones, failback_after_ms)`、`members()`、`cluster_status()`、`conninfo(target, ...)`（会话进程通过本机 gRPC 调用后台进程里的 AdminService） |
| `managed_conf.rs` | 原子读写 `$PGDATA/pg_synod/managed.conf` |

**安全启动。** 已入组的节点每次启动都由 `_PG_init` 创建 `standby.signal`：前主库重启后必须重新被选举才能接受写入。整个集群重启后，所有节点都以备库启动，原主库的控制器发现自己“应为主库却在恢复中”，发起重新选主。

**部署要求。**

- `postgresql.conf` 包含 `include_if_exists = 'pg_synod/managed.conf'`（文件内容的样例见仓库的 `conf/`）；`primary_conninfo`、`primary_slot_name`、`synchronous_standby_names` 不能在其他地方设置（`pg_basebackup -R` 会写入 `postgresql.auto.conf`，不要用 `-R`）。
- 开启 data checksums 或 `wal_log_hints`（pg_rewind 需要；PG18 的 initdb 默认开启 checksums）。两者都没开时，`synod.bootstrap()` 和 `synod.join()` 拒绝执行；已入组的成员在后台进程启动时记一条警告。否则故障转移后分叉的成员每次回卷都会失败，只能整个重新 clone。
- systemd：`ExecStartPre=synod preflight -D $PGDATA`（pg_rewind、pg_basebackup 不在 PATH 中时加 `--pg-rewind`、`--pg-basebackup`），`Restart=always`。降级、rewind 和重建都通过“关机 → 由 systemd 拉起”完成。

**`synod preflight`。** 发现 `needs_rewind` 时调用 pg_rewind；先把本节点的配置文件和 `pg_synod/` 目录（Raft 身份与日志）保存到数据目录旁边，rewind 后恢复，避免被源节点的同名文件覆盖；完成后留下 `standby.signal`。中途中断的运行会在下次从保存的副本恢复。pg_rewind 失败时，若 `synod.auto_reclone` 开启（默认），改为重新 clone。发现 `needs_reclone` 时重新 clone，见下文“自动重新入组”。

**自动重新入组。** 旧主库重启后由安全启动转为备库，WAL 分叉时自动 rewind，这些前面已经说明。剩下两种情况原来需要人工重新 clone，现在也自动完成：

- 备库无法流复制：需要的 WAL 已被主库回收（promote 后补建槽之前，或槽因 `max_slot_wal_keep_size` 失效）。主库的控制器会删除失效的槽并重新创建。备库的控制器在复制配置已生效、没有进行中的主库更替、wal_receiver 停止、replay 也不前进超过 `synod.reclone_after`（默认 5 min）时（从归档恢复 WAL 时没有流复制，但 replay 在前进，不算卡住；主库拒绝它所要的 WAL 时，wal_receiver 每隔几秒会短暂地进入流复制状态再失败；只有连续两个周期都在流复制才算恢复，否则这种备库永远不会被判定为卡住），写入 `pg_synod/needs_reclone`（内容为主库 conninfo）并关机。主库真的宕机时会先发生故障转移，更替期间不计时。这样的备库落后于主库，它的数据主库都有，丢弃是安全的。
- pg_rewind 失败（例如源库缺少所需的 WAL）。

preflight 用 pg_basebackup 把主库数据复制到数据目录内部的 `pg_synod/reclone/`（保证与数据目录在同一文件系统），复制完整之前不动原数据，失败就丢弃半成品，下次再试。复制完成后逐项替换：PG 的数据（`base`、`global`、`pg_*` 目录、`PG_VERSION`、`backup_label` 等）用新的；本节点自己的文件保留，包括配置文件、`pg_synod/`（Raft 身份）、证书、日志目录，以及其他不属于数据布局的文件。被替换的旧数据先移到 `pg_synod/replaced/`，完成后删除。每一步都是一次 rename，中断后重跑会从停下的地方继续。不支持数据目录之外的表空间。`synod.auto_reclone = off` 关闭这两种自动处理。

实测（三个 PG18 数据节点 + witness，主库 `max_slot_wal_keep_size = 32MB`）：停掉 pg2，主库写入约 100 MB WAL 后 pg2 的槽失效，主库自动重建槽。pg2 重启后报 “requested WAL segment … has already been removed”，约 10 s（`reclone_after = 10s`）后请求重建并关机。preflight 重新 clone 后，pg2 立即恢复流复制，数据行数与主库一致，节点身份不变，集群健康。

**`synod clone`。** 从现有成员创建新成员的数据目录，最好从主库复制（原因见下文的复制槽）。`--target` 给出任一成员的组通信地址，clone 会向它查询当前主库，用主库的复制连接串（成员的 `synod.replication_conninfo`）复制，主库更替进行中时拒绝；访问组通信端口需要的 TLS 和集群密钥参数与 `synod status` 相同。`--source` 直接给出复制源的连接串。两者只能给一个：

```bash
synod clone -D /data/pg2 --target 10.0.0.3:7432 --auth-secret-file /etc/synod/cluster.secret \
  --node-id 2 --node-name pg2 --local-address 10.0.0.2:7432 \
  --replication-conninfo "host=10.0.0.2 port=5432 user=replicator"
# 或者指定复制源：
synod clone -D /data/pg2 --source "host=10.0.0.1 port=5432 user=replicator" \
  --node-id 2 --node-name pg2 --local-address 10.0.0.2:7432 \
  --replication-conninfo "host=10.0.0.2 port=5432 user=replicator" [--set port=5433]
pg_ctl -D /data/pg2 start
psql -c "SELECT synod.join()"
```

它用 `pg_basebackup --wal-method=stream`（不加 `-R`）复制数据，然后：删除源节点的 `raft.redb`、入组标记、rewind 标记和 managed.conf；从 `postgresql.auto.conf` 中去掉受管设置和源节点的 `synod.*` 设置，写入本节点的设置和 `--set` 指定的覆盖项（auto.conf 最后被读取，优先级最高）；创建 `standby.signal`；检查 `postgresql.conf` 是否 include 了 managed.conf、是否预加载了 pg_synod。不启动服务器：节点运行起来后才能加入集群。

复制槽：pg_basebackup 带 `--create-slot --slot=synod_pg_<id>`，在复制任何数据之前先在源上建好新成员自己的槽，从备份开始的位置起保留 WAL，直到新成员流复制追上。新成员入组后主库直接沿用这个槽。以前槽要等入组时才由主库按当时的位置创建，从备份结束到入组之间的 WAL 没有保护；这期间若有 checkpoint（例如另一个成员克隆时的 fast checkpoint）回收了这些段，新成员会一直报 “requested WAL segment … has already been removed”。同名的槽已经存在时（重新克隆一个已有成员）直接使用它。用 `--source` 指向备库时，槽建在那个备库上，只能保护备库的 WAL，而新成员是从主库流复制的，所以中间那段仍可能缺失，只能靠 `wal_keep_size` 或自动重新 clone 补救；用 `--target` 总是从主库复制，没有这个问题。

为了不误删这种还没有成员认领的槽，主库删除不属于任何成员的 `synod_` 槽之前会等它闲置满 1 小时（第一次发现时记一条日志），失效的槽（WAL 已丢失）立即删除。被移除成员的槽、旧主库降级后留下的槽同样按这个规则处理；备库每分钟检查一次，清理留在本机的这类槽。

**`synod status`。** 显示某个成员看到的集群状态并给出健康结论：

```bash
synod status -D /data/pg1          # 从数据目录的配置里读取 synod.local_address
synod status --address 10.0.0.2:7432 --json
```

内容包括：集群 ID、Raft leader、主库、任期与时间线、同步配置（及未确认的变更数）、进行中的主库更替（阶段、被替换的主库、各节点上报的位置、胜者），以及每个成员的角色、运维状态、运行状态（primary / streaming / standby / read-write / witness / unreachable）、WAL 位置、相对主库的落后字节数和最近一次心跳的时间。心跳只到达 leader，非 leader 成员会把请求转发给 leader。

健康结论列出问题：未引导、没有 Raft leader、主库更替进行中、成员不可达（超过 3 秒没有心跳）、备库未在流复制、非主库可写、同步配置变更未确认、宽松模式下已降级为异步复制、主库不在首选 zone。退出码：0 健康，1 降级，2 用法错误，3 无法连接，便于接入监控。

**管理命令。** synod 不经数据库连接，直接通过任一成员的 AdminService 修改集群，与 `synod.*` 的 SQL 管理函数等价。成员地址用 `--address` 或 `-D`（读取数据目录里的 `synod.local_address`），TLS 和集群密钥参数与 `synod status` 相同；成员可以用名字或 id 指定。

| 命令 | 作用 |
|---|---|
| `synod switch-over --target pg2 [--no-wait] [--timeout 60]` | 计划内切换；默认等到目标就任主库。目标落后时选举可能改选其他成员，这时报告实际的新主库并以 1 退出 |
| `synod pause` / `synod resume` | 维护模式 |
| `synod restart [--all] [--no-wait] [--timeout 600]`、`synod restart --cancel` | 滚动重启有待生效设置的成员（`--all` 为全部数据成员）；默认等到全部完成，并确认这些成员不再报告待重启设置 |
| `synod set <name> <value>`、`synod reset <name>` | 集群级设置 |
| `synod set-sync-mode strict\|relaxed` | 同步模式 |
| `synod set-role <member> voter\|learner\|witness`、`set-weight <member> <0-255>`、`set-admin <member> online\|maintenance`、`set-zone <member> <zone>`、`remove-member <member>` | 成员属性与移除 |
| `synod set-zone-priority dc1,dc2 [--failback-after <ms>]` | 机房优先级与自动回切 |
| `synod set-upstream <conninfo> [--slot <slot>]`、`synod promote-cluster` | 备用集群：更换上游、容灾提升 |
| `synod add-external-slot <name>`、`synod drop-external-slot <name>` | 为集群外的消费者（如备用集群）维护跨故障转移的物理槽 |

退出码：0 完成，1 被集群拒绝或没有在超时内完成，2 用法错误（参数在连接集群之前就校验），3 无法连接。

实测（e2e `admin-cli.sh`）：用这些命令完成设置下发、改机房和权重、改角色、维护模式开关、切换到 pg2（命令在新主库就任后返回）、下发 `max_connections` 后滚动重启；未知成员和非法权重以 2 退出，连不上以 3 退出，移除 voter 被拒绝以 1 退出。

**`synod witness`。** 只投票、不运行 PG 的 Raft 成员，用于两个数据节点（例如两机房各一个）时凑出奇数票：

```bash
synod witness --node-id 9 --node-name witness --listen 10.0.0.9:7432 \
  --data-dir /var/lib/synod-witness --seed 10.0.0.1:7432 \
  --auth-secret-file /etc/synod/cluster.secret
```

首次启动通过 `--seed` 以 Witness 角色入组；之后的启动从自己的 Raft 状态认出已是成员（若状态机还在重放日志，就等它追上），不再入组。用同一个 ID 和空数据目录再次入组会被拒绝，因为 Raft 节点 ID 不能复用。witness 保存 Raft 日志、参与投票，也可能当选 Raft leader 并承担故障检测与选主；它不进同步备库列表，不上报 WAL 位置，不会当选主库，也不需要复制槽。`--lease-time` 和 `--failover-timeout` 要与数据节点的 `synod.lease_time`、`synod.failover_timeout` 一致。运行到 SIGINT 或 SIGTERM 为止，适合交给 systemd 管理；SIGHUP 重新读取密钥文件。安全相关的参数与数据节点一致（见第 8 节的集群密钥和 mTLS）。

实测（两个 PG18 数据节点 + witness）：硬杀主库后，witness 当选 Raft leader，约 9 秒内把另一个数据节点提升为主库。

**端到端验证（三个 PG18 实例，一主两备）。**

| 场景 | 结果 |
|---|---|
| 组建集群 | 备库由控制器配置 primary_conninfo 和复制槽，以 quorum 同步备库流复制；同步配置被确认；同步提交正常 |
| 硬杀主库 | 约 10 s 完成故障转移（5 s 故障检测 + 选举 + promote），另一备库立即跟随新主库 |
| 旧主库重启 | 安全启动为备库；WAL 未分叉时直接跟随 |
| 计划内切换 | 旧主库隔离并关机，重启后上报，目标当选 |
| 整个集群重启 | 全部以备库启动，自动选出主库 |
| 旧主库有未复制的 WAL | 识别分叉、请求 rewind 并关机；preflight 执行 pg_rewind（分叉点与集群记录一致）后重新入组 |

**同步模式。** 默认 strict：提交必须得到 k 个同步备库确认，RPO = 0。`SELECT synod.set_sync_mode('relaxed')` 切换到宽松模式：主库健康、而所有候选备库（Voter，不含主库）连续 `failover_timeout` 都没有在流复制（心跳新鲜、处于恢复中且 wal_receiver 在流复制）时，leader 提交 `SetSyncDegraded`，同步配置经普通的配置变更改成 k = 0，主库按异步复制继续写入；任一候选备库恢复流复制后自动退出降级。降级本身就是一次配置变更，覆盖条件随之变为“需要旧主库自己的上报”，所以降级期间主库宕机不会自动故障转移，因为只有它拥有降级期间的提交。切回 strict 立即退出降级。`synod status` 和 `synod.cluster_status()` 显示模式与是否降级，降级会列为问题。

实测（两个 PG18 数据节点 + witness，relaxed）：硬杀 pg1，9 s 后 pg2 提升，再过 5 s 降级，第 14 s 写入成功；pg1 重启后同步恢复。

**维护模式。** `SELECT synod.pause()`（或 `synod pause`）暂停自动故障转移，`SELECT synod.resume()`（`synod resume`）恢复，相当于 Patroni 的 pause。它解决的问题是：安全启动会让重启后的主库以备库身份起来、请求重新选主，而选举在平局时偏向“不是旧主库”的成员，所以为了小版本升级等原因原地重启主库，以前必然换主。暂停期间：

- leader 不因主库心跳中断而发起故障转移，也不做机房回切。故障检测和回切的计时在恢复时重新开始，暂停期间的时间不会累计成一次故障转移。
- 主库原地重启后仍会发起重新选举（它以备库身份起来，必须重新 promote），但这时选举把旧主库排在 switchover 目标之后、机房优先级之前，并像 switchover 等目标那样最多等一个 `failover_timeout` 让它上报，所以它重新当选。WAL 仍然优先：有备库比它领先时还是选备库。重新 promote 会产生一个新时间线，备库随即跟上，主库所在的机器和连接串都不变。
- 手动 switchover、同步配置维护、宽松模式降级都照常工作。
- 主库真的宕机时不会有备库接替，直到 `synod.resume()`（或手动处理）；所以 `synod status` 把维护模式列为问题（退出码 1），`synod.cluster_status()` 有 `failover_paused` 列，HTTP 状态 JSON 和 `/metrics`（`synod_failover_paused`）也会显示。

实测（e2e `maintenance.sh`）：暂停后原地重启主库，约 2 s 后它重新成为主库并接受写入；主库停机 12 s（超过 5 s 的故障转移超时）期间没有备库接替，重新启动后它继续当主库，数据完整；恢复后集群立即回到健康状态，主库崩溃时 6 s 内由备库接替。

**HTTP 健康端点。** 设置 `synod.http_address`（如 `0.0.0.0:8008`）后，每个成员提供给负载均衡用的健康检查。路径与 Patroni 同名，现有的 HAProxy 配置可以直接用：检查通过返回 200，不通过返回 503，响应体都是本节点状态的 JSON。

| 路径 | 返回 200 的条件 |
|---|---|
| `/primary`、`/master`、`/read-write` | 本节点是已就任的主库（不在更替中）、持有租约、可写 |
| `/replica`、`/standby` | 本节点是正在流复制的备库；带 `?lag=16MB` 时，还要求 replay 与主库提交位置的差距不超过该值 |
| `/read-only` | 以上任一 |
| `/sync`、`/synchronous` / `/async`、`/asynchronous` | 流复制中的备库，且在 / 不在当前同步法定集合中 |
| `/health` | PG 在运行且在上报（超过 failover_timeout 没有上报视为卡住）；witness 上要求 Raft 有 leader |
| `/`、`/status` | 总是 |
| `/metrics` | 总是：Prometheus 指标 |

**Prometheus 指标**（`/metrics`，文本格式 0.0.4）：

| 指标 | 含义 |
|---|---|
| `synod_node_info{node_id,name,zone,cluster}` | 本节点身份 |
| `synod_role{role}` | 本节点角色（primary、replica、standby、read-write、witness、down），当前角色为 1 |
| `synod_lease_valid`、`synod_raft_leader`、`synod_raft_term`、`synod_raft_last_log_index`、`synod_raft_last_applied_index` | 租约与 Raft |
| `synod_cluster_primary_id`、`synod_cluster_term`、`synod_cluster_timeline`、`synod_transition_in_progress` | 主库纪元；`synod_cluster_term` 每次主库更替加一，可用来对故障转移计数 |
| `synod_members{role}`、`synod_sync_quorum_k`、`synod_sync_standbys`、`synod_sync_unconfirmed_configs`、`synod_sync_relaxed`、`synod_sync_degraded` | 成员与同步配置 |
| `synod_pg_up`、`synod_pg_in_recovery`、`synod_pg_wal_receiver_streaming`、`synod_pg_timeline`、`synod_pg_flush_lsn_bytes`、`synod_pg_replay_lsn_bytes` | 本地 PG |
| `synod_archive_waiting_segments`、`synod_archive_stalled_seconds`、`synod_archive_stalled`、`synod_archive_failed_count`、`synod_archive_slot_retained_bytes`、`synod_cluster_archived_lsn_bytes` | 归档：本节点等待归档的段数、最老的段已经等了多久、是否超过 `synod.archive_stall_timeout`、`pg_stat_archiver.failed_count`、`synod_archive` 槽在本节点保留的 WAL，以及集群记录的已归档位置 |
| `synod_member_heartbeat_age_seconds{member}`、`synod_member_flush_lsn_bytes{member}`、`synod_member_replay_lsn_bytes{member}`、`synod_member_replay_lag_bytes{member}`、`synod_member_archive_waiting_segments{member}`、`synod_member_archive_stalled{member}`、`synod_member_archive_slot_retained_bytes{member}` | 只由 Raft leader 报告：各成员最近一次心跳 |
| `synod_commit_position_bytes`、`synod_flow_control_delay_seconds` | 扩展自己的指标：主库提交位置、当前流控延迟 |

建议的告警：`synod_pg_up == 0`；`max(synod_role{role="primary"}) == 0` 持续超过 30 s（没有主库）；`synod_sync_degraded == 1`；`synod_member_replay_lag_bytes` 过大；`synod_member_heartbeat_age_seconds > 3`；`increase(synod_cluster_term[1h]) > 0`（发生过主库更替）；`synod_archive_stalled == 1` 或 `increase(synod_archive_failed_count[10m]) > 0`（归档失败，主库和备库都在堆积 WAL），`synod_archive_slot_retained_bytes` 接近磁盘余量。

端点运行在 pg_synod 进程的 tokio 运行时里，判定只用组通信层已有的信息：控制器每个周期上报的本地状态、租约和集群状态。故障转移期间没有成员通过 `/primary`。`synod witness --http <addr>` 让 witness 提供同样的端点。

端点本身不做认证，但能看到成员、角色和复制延迟等拓扑信息，所以可以从两方面收紧：

- **HTTPS**：同时设置 `synod.http_cert_file` 和 `synod.http_key_file`（PEM，相对路径相对于数据目录）后只提供 HTTPS，明文请求得不到回答。不要求客户端证书：负载均衡和监控只是读健康状态，不需要证明身份。HAProxy 用 `check-ssl`（必要时加 `verify required ca-file …`），Prometheus 用 `scheme: https`。证书放在数据目录里时，`synod clone` 会把它连同配置一起带到新成员；证书需要包含各成员的地址，或者每个成员换成自己的证书。
- **来源白名单**：`synod.http_allow` 列出允许访问的 IP 地址和 CIDR 网段（逗号或空格分隔，例如 `10.0.0.0/8, 192.168.1.5, ::1`），IPv4 客户端经双栈套接字到来时按 IPv4 地址匹配。其他地址的连接在读取请求之前就被关闭，不会得到任何回答，TLS 握手也不进行。留空则不限制。

这三个设置都只在启动时读取。witness 对应 `--http-cert`、`--http-key`、`--http-allow`。

HAProxy 示例：

```
listen primary
    bind *:5000
    option httpchk GET /primary
    http-check expect status 200
    default-server inter 1s fall 2 rise 2 on-marked-down shutdown-sessions
    server pg1 10.0.0.1:5432 check port 8008
    server pg2 10.0.0.2:5432 check port 8008
    server pg3 10.0.0.3:5432 check port 8008
```

**libpq 路由。** 不用代理时，客户端可以用多主机连接串，配合 `target_session_attrs` 自己找到主库：

```bash
synod conninfo -D /data/pg1 --dbname app --user alice
# host=10.0.0.1,10.0.0.2,10.0.0.3 port=5432,5432,5432 dbname=app user=alice target_session_attrs=read-write connect_timeout=3
psql -c "SELECT synod.conninfo('standby', 'app', 'alice', load_balance => true)"
```

- 主机和端口取自各成员的 `pg_conninfo`（即 `synod.replication_conninfo`，支持 key=value 和 URI 形式），所以它要写客户端也能访问的地址；没有 host 的成员会报错。
- target：`primary`（`read-write`，只列 Voter，当前主库排第一）、`standby`、`prefer-standby`（libpq 14+；包括 Learner，当前主库排最后）、`any`。`--zone <zone>`（SQL 的 `zone` 参数）把客户端所在 zone 的成员排在前面。
- 默认带 `connect_timeout=3`：libpq 默认无限等待，遇到断电主机时会卡住，到不了下一个主机。`--load-balance` 加上 `load_balance_hosts=random`（libpq 16+，旧版本会拒绝这个选项）；`--uri` 输出 `postgresql://` 形式。
- 这样做是安全的，因为不该当主库的节点要么已被隔离（拒绝新连接），要么在恢复中（`read-write` 不会选中它）。

实测（三个 PG18 数据节点 + witness，都开启 HTTP）：各端点的返回符合角色；primary 连接串落在主库，standby 连接串加负载均衡时分散到两个备库。硬杀主库后，同一个连接串约 14 s 后写入成功，落在新主库上；`/primary` 换成新主库，宕机节点的端口无响应。旧主库 rewind 后重新入组，`/replica` 和 `/sync` 返回 200。

**回调与 VIP。** `synod.callback` 指向一个脚本，本节点启动、角色变化和停止时运行。调用方式与 Patroni 相同，现成的 Patroni 回调脚本可以直接使用：`<脚本> <action> <role> <集群名>`。

- action：`on_start`（worker 启动后第一次确定角色）、`on_role_change`、`on_stop`（服务器停止之前）。
- role：`primary`（集群已记录它为主库且它持有租约）、`replica`（在恢复中）、`demoted`（被隔离，即将关机并以备库身份重启）。提升过程中不报告，等新纪元记录之后才报 `primary`；租约短暂失效也不会来回报告。
- 环境变量：`SYNOD_ACTION`、`SYNOD_ROLE`、`SYNOD_CLUSTER`、`SYNOD_NODE`、`SYNOD_NODE_ID`、`SYNOD_ZONE`、`SYNOD_PRIMARY`、`SYNOD_TIMELINE`、`PGDATA`。
- 脚本在独立线程里按顺序执行，每次最多 `synod.callback_timeout`（默认 30 s），超时被杀。输出写到 `$PGDATA/pg_synod/callback.log`（超过 1 MB 时轮转），结果记入服务器日志。用文件而不用管道，是为了让留下后台进程的脚本不会卡住执行器。线程屏蔽了所有信号，PG 的信号处理只在 worker 主线程上运行；脚本本身的信号屏蔽是清空的。
- 被隔离时（`demoted`）、服务器停止前（`on_stop`，包括为降级、rewind、重新 clone 而关机，以及管理员停库），worker 等脚本执行完再继续，最多等超时的两倍（排在前面的回调也要算进去）。这样旧主库会先释放 VIP，再关机；新主库要等故障检测和选举之后才产生。

VIP 有两种做法：

- 回调：`contrib/callbacks/vip.sh` 在成为主库时添加地址并发送免费 ARP，其余情况一律删除地址。它需要 root，示例里注明了只放行 `ip addr add/del` 和 `arping` 的 sudoers 写法。局限：主库的 PG 进程如果被直接杀掉（`kill -9`、OOM），回调没有机会运行，VIP 会留在旧主机上，直到旧主库重启时由 `on_start replica` 删除。这段时间新主库也持有 VIP，靠免费 ARP 把流量引过去。主机整体宕机则不受影响。
- keepalived：`contrib/keepalived/keepalived.conf` 以 `/primary` 健康检查作为 track_script。检查失败的实例进入 FAULT 状态，只有真正的主库能持有 VIP。keepalived 以 root 运行，不需要 sudo，也没有上面的局限，在意这一点时推荐用它。

实测（三个 PG18 数据节点 + witness，`vip.sh` 跑在模拟 `ip` 命令上）：

| 场景 | 结果 |
|---|---|
| 组建集群 | VIP 只在 pg1 |
| 切换到 pg2 | 依次为 `pg1 demoted`、`pg1 on_stop`、`pg1 on_start replica`、`pg2 on_role_change primary`；旧主库先释放，新主库后获得 |
| 管理员停止主库 pg2 | `on_stop primary` 立即释放 VIP，6 s 后新主库获得 |
| 主库 PG 被 kill -9 | 宕机期间两个节点都持有 VIP；旧主库重启后由 `on_start replica` 删除，只剩新主库 |

**集群级设置。** `SELECT synod.set_setting('work_mem', '64MB')` 把设置写入 Raft 复制的集群状态，每个数据节点把它写进 managed.conf 并 reload；`synod.set_setting(name, NULL)` 删除。

- 状态机检查名称（小写，最多带一个点用于扩展的设置），拒绝 pg_synod 管理的设置、`synod.*`，以及会让成员无法启动或复制的设置：`data_directory`、各配置文件路径、`shared_preload_libraries`、`hot_standby`、`cluster_name`；`wal_level` 只能是 replica 或 logical。
- 值由 PG 自己校验：调用 `set_config_option(..., changeVal = false)`，按服务器启动时的规则只解析不生效，所以需要重启的设置不会被误判。`set_setting` 先在调用它的会话里校验，不合法直接报 PG 自己的错误。每个节点写入前也会再校验一次（节点之间版本或扩展可能不同）：自己的服务器不接受的设置不写进文件，在日志里说明原因。这样配置文件里永远不会出现让节点重启失败的值。
- 需要重启的设置写入后显示 pending_restart，等各节点重启时生效，pg_synod 不会自动重启。`synod.settings()` 列出每个设置在本节点的实际值、是否等待重启、本节点是否接受。
- managed.conf 在 postgresql.conf 之后被 include，所以集群设置覆盖 postgresql.conf；某个节点用 ALTER SYSTEM（postgresql.auto.conf）设置的值仍然优先，可以当作该节点的本地例外。

**多机房 zone 优先级。** 成员的 zone 在入组时取自 `synod.zone`，之后可以用 `synod.set_zone(id, zone)` 修改。`synod.set_zone_priority(ARRAY['dc1', 'dc2'], failback_after_ms => 60000)` 设置主库的 zone 偏好：

- 选主时，在持有最新 WAL 的成员之间优先选 zone 排名靠前的（未列出的 zone 排在所有列出的之后），然后才比较是否旧主库、weight 和 id。不会为了 zone 选一个 WAL 更少的成员。
- 自动回切：`failback_after_ms` 大于 0 时，若主库所在 zone 不是最优，而更优 zone 里有一个 Online 的 Voter 心跳新鲜、正在流复制、flush 落后主库不超过 16 MiB，并且对同一目标连续满足该时长，Raft leader 就发起计划内切换把主库切过去。主库更替期间、降级时、主库不健康时不会回切；换 leader 或任期变化后重新计时。
- `synod status` 显示每个成员的 zone 和优先级；主库不在首选 zone 时列为问题。`synod_node_info` 带 zone 标签；`conninfo --zone` 把同 zone 的成员排在前面。
- 同步提交的 quorum（`ANY k`）不区分 zone，跨 zone 的提交保证要靠成员分布和 k 来保障。

实测（三个 PG18 数据节点：pg1、pg3 在 dc1，pg2 在 dc2；witness；用一个循环代替 systemd 拉起关机的成员）：

| 场景 | 结果 |
|---|---|
| `set_setting('work_mem', '16MB')` | 1 s 内三个节点 `SHOW work_mem` 都是 16MB；删除后恢复默认 |
| `set_setting('max_connections', '150')` | 提示需要重启；备库上 `synod.settings()` 显示本地值 100、pending_restart、接受 |
| `set_setting('work_mem', 'lots')` | 报错 `invalid value for parameter "work_mem": "lots"` |
| 优先级 dc1 > dc2，硬杀 pg1（dc1） | pg2、pg3 的 WAL 同样新，选中 dc1 的 pg3，而不是 id 更小的 pg2 |
| 手动切换到 pg2（dc2），回切 5 s | 约 7 s 后主库自动回到 dc1（pg1） |

**备用集群（跨地域容灾）。** 一个完整的 pg_synod 集群（自己的 Raft、成员和 witness）可以作为另一个集群的下游：它的“主库”是一个备用 leader，一直处于恢复状态，从上游流复制；其他成员再从备用 leader 级联复制。

```bash
# 在容灾机房：从上游复制第一个成员，用自己的集群名和 seeds
synod clone -D /data/dr1 --source "host=10.0.0.1 port=5432 user=replicator" --node-id 1 --node-name dr1 \
  --local-address 10.1.0.1:7432 --replication-conninfo "host=10.1.0.1 port=5432 user=replicator" \
  --set synod.group_name=dr --set synod.seeds=10.1.0.1:7432,10.1.0.2:7432
pg_ctl -D /data/dr1 start
psql -c "SELECT synod.bootstrap(upstream => 'host=10.0.0.1,10.0.0.2 port=5432 user=replicator')"
# 其他成员从 dr1 复制并 join，与普通集群相同
```

- 引导时带 `upstream`（可选 `upstream_slot`）就是备用集群，引导节点必须是上游的备库。上游连接串写入集群状态；备用 leader 的 managed.conf 里 `primary_conninfo` 指向它（加上本成员名作为 `application_name`），并为级联复制的成员维护复制槽。上游最好写成多主机连接串或 VIP：上游集群故障转移后，备用 leader 照样能连上新主库，PostgreSQL 会沿着上游的新时间线继续（`recovery_target_timeline = latest`），从上游的备库级联复制也可以。
- 备用集群自己不产生提交，所以不需要同步配置的覆盖条件：同步配置变更立即视为已确认，选举只看谁的 WAL 最新。备用 leader 宕机时照常发起故障转移，但胜者不 promote，只是改为从上游复制，并保持在上游的时间线上（`Promoted` 在备用集群里不要求时间线前进）；集群也不做分叉判断，历史由上游决定。备用集群里出现可写的成员会被隔离。
- 故障检测把处于恢复中的备用 leader 的心跳也算作存活；宽松模式降级、机房回切不在备用集群里进行；维护模式、switchover、滚动重启照常可用。
- `synod.set_upstream(conninfo, slot)`（`synod set-upstream`）更换上游；`synod.promote_cluster()`（`synod promote-cluster`）做容灾切换：集群不再跟随上游，备用 leader 按普通流程请求重新选举，胜者 promote 产生新时间线，集群变成普通集群。普通集群不能再变回备用集群。上游集群不会收到通知，切换前要确保应用不再往上游写。
- 状态：`synod status` 显示 `upstream ... [standby cluster]`，备用 leader 的状态是 `standby-leader`，没有从上游流复制时才算问题；复制延迟相对于备用 leader 计算。`synod.cluster_status()` 有 `upstream` 列，HTTP 有 Patroni 同名的 `/standby-leader`。
- 一致读：`synod.read_consistency = before` 在备用集群里以备用 leader 收到并落盘的位置为准：语句开始前，等本成员 replay 到备用 leader 当时的接收位置（备用 leader 自己也等 replay 追上它收到的 WAL）。读到的是整个备用集群当时拥有的数据，不是上游的最新提交。
- 上游槽：上游是 pg_synod 集群时，在上游执行 `SELECT synod.add_external_slot('dr')`（或 `synod add-external-slot dr`）登记一个外部槽 `synod_ext_dr`，备用集群引导时用 `upstream_slot => 'synod_ext_dr'`。外部槽记在上游的集群状态里：主库维护它，消费者每前进一个 WAL 段（16 MiB）就把位置写进集群状态；每个可当选的备库（Online 的 voter）维护一个同名副本，用 `pg_replication_slot_advance` 推进到“上报的位置”和“自己 replay 位置”中较小的那个。所以上游故障转移后，新主库上已经有这个槽，保留着消费者还需要的 WAL（最多多保留一个段）。`synod.external_slots()` 和 `synod status` 显示外部槽及上报的位置，`synod.drop_external_slot(name)` 取消登记，副本按未用槽的规则一小时后删除。上游不是 pg_synod 时，`upstream_slot` 是上游上手工建好的普通槽。
- 从上游 clone 第一个成员时，clone 会在上游留下 `synod_pg_<id>` 槽，上游在 1 小时后自动删除它（见 clone 的复制槽一节）；两个集群的节点 ID 最好不重叠，以免与上游自己成员的槽同名。

实测（e2e `standby-cluster.sh`，集群 A：pg1、pg2、witness；集群 B：pg4、pg5、witness 8）：B 引导后健康，A 的写入到达 pg4 和 pg5；pg4 宕机后约 9 s 由 pg5 接任备用 leader，没有 promote，继续从 A 复制，pg4 恢复后跟随 pg5；A 的主库宕机、pg2 提升到新时间线后，B 的两个成员都跟上了新时间线，而且是通过 pg2 上早已存在的 `synod_ext_dr` 副本继续复制；B 的 pg5 以 `before` 一致读读到了 pg4 已收到的全部行；`synod promote-cluster` 后约 2 s B 选出可写的主库，数据完整，状态里不再有上游。

**WAL 归档与备份。** 归档用 PostgreSQL 自己的设置：`archive_mode` 写在各成员的 postgresql.conf 里（改它需要重启，可以用滚动重启），`archive_command`、`restore_command` 用 `synod.set_setting` 下发成集群设置。pg_synod 负责的是故障转移前后归档不断档，以及从备份重建成员。

- 断档从哪来：`archive_mode = on` 时只有主库归档，备库收到的段直接标成已归档（`archive_status/*.done`）。主库归档落后时（归档存储不可用、或者只是慢）宕机，它没来得及归档的段只在备库上有，而新主库不会再归档它们：归档从这里断开，基础备份加归档做 PITR 会停在断点之前。
- 进度：主库每个周期看 `pg_wal/archive_status`，最老的 `.ready` 段的起点（没有就是正在写的段的起点）就是“这之前都归档了”的位置。它每前进一个段，主库就把它写进集群状态（`ReportArchived`）；`archive_mode` 不是 `on` 时写入空值。`synod status` 显示 `archive  archived up to ...`，`synod.cluster_status()` 有 `archived_lsn` 列。
- 保留：有进度时，主库和每个可当选的备库都维护一个物理槽 `synod_archive`，推进到上报的位置（备库不超过自己的 replay）。所以备库保留着主库还没归档的 WAL，归档不可用多久就保留多久，与主库自己的行为一样，磁盘要按此预留。
- 补归档：新主库 promote 之后、上报自己的进度之前，把祖先时间线上从上报位置到时间线切换点之间的完整段重新标成 `.ready`（`Action::Rearchive`），交给自己的 archiver；每条时间线只做一次，记在 `pg_synod/rearchived`。切换点所在的段由 PostgreSQL 自己以 `.partial` 归档；时间线不从段边界开始时，它的第一个段也不补（跟随过切换的备库只从切换点开始写了这个文件，内容与原主库的不同）。补归档的段可能有一部分旧主库其实已经归档了（最后一次上报之后），所以 `archive_command` 遇到内容相同的已有文件要返回成功，这也是 PostgreSQL 文档的建议；pgBackRest、WAL-G 都是这样。补归档时如果某个段已经不在 pg_wal 里（例如这个节点不是 Online 的 voter），日志会给出警告。
- `archive_mode = always` 时每个成员都归档自己收到的 WAL，不存在这个问题，pg_synod 不做上面这些。
- 从备库恢复：设置了 `restore_command` 的备库，主库已经回收它要的 WAL 时会从归档取。这时 wal_receiver 没有流复制，但 replay 在前进，不算卡住，不会触发重新 clone。
- 从备份重建：`synod.clone_command` 设置一个恢复备份的 shell 命令，`%p` 是要恢复到的目录（也在 `$PGDATA` 里），例如 `pgbackrest --stanza=main restore --pg1-path=%p`、`wal-g backup-fetch %p LATEST`。设置后，preflight 重新 clone 时先用它把备份恢复到 `pg_synod/reclone/`，失败再退回 pg_basebackup；恢复出的 `recovery.signal` 会被丢弃（否则会在归档的末尾 promote），换成 `standby.signal`。节点自己的 managed.conf 保留着集群设置里的 `restore_command` 和指向主库的 `primary_conninfo`，所以它先从归档追到最新，再接上流复制。大库从备份恢复不占主库的带宽和 I/O。
- 新成员同样可以从备份创建：`synod clone --clone-command '<命令>' --target <地址>`。这时不再从主库复制，也不建槽（成员 join 后主库会建）；managed.conf 只保留集群设置，给了 `--target` 时取集群当前的，否则取备份里的，服务器在控制器运行之前就有 `restore_command`。`restore_command` 哪里都没有设置时 clone 会警告。

- 监控：每个成员在心跳里带上本节点等待归档的段数、最老的段已经等了多久、`pg_stat_archiver.failed_count`，以及 `synod_archive` 槽保留的 WAL 量，`/metrics` 里都有（见“Prometheus 指标”）。等待时间超过 `synod.archive_stall_timeout`（默认 5 min）就算归档停滞：`synod status` 把它列为问题（退出码 1），例如“archiving on pg1 has made no progress for 6m 10s: 12 WAL segment(s) wait, and the standbys keep them too”，归档一行也会列出各成员等待的段数。归档停滞不影响故障转移，但主库和可当选的备库都会持续堆积 WAL，直到磁盘写满。

实测（e2e `archive.sh`，三个数据成员 + witness，`max_wal_size = 32MB`）：做一个不含 WAL 的基础备份；归档不可用期间主库写了 6000 行、切换了 6 个段并做 checkpoint，备库也做 restartpoint；主库崩溃后新主库把旧时间线上未归档的段交给 archiver，归档恢复后全部归档完成。用基础备份加归档恢复出的实例有全部 8000 行。随后旧主库按 `synod.clone_command` 从这个备份重新 clone，从归档追到新时间线并恢复流复制；新成员 pg4 用 `synod clone --clone-command` 从同一备份创建，join 后同样追上，数据完整。不做补归档时，恢复出的实例停在归档断开的地方。归档不可用期间，pg1 的 `/metrics` 显示等待的段数，pg2 的 `synod_archive_slot_retained_bytes` 超过 5 个段，`synod.archive_stall_timeout = 3s` 之后 `synod status` 报告归档停滞并以退出码 1 结束。

**从备份恢复出新集群。** 误删数据之后，需要回到某个时间点；或者整个集群都没了，只剩备份和归档。`synod restore` 把一个备份变成新集群的第一个成员：

```bash
synod restore -D /data/r1 --clone-command 'pgbackrest --stanza=main restore --pg1-path=%p' \
  --target-time '2026-12-18 10:42:00+08' \
  --node-id 1 --node-name r1 --local-address 10.0.2.1:7432 \
  --replication-conninfo "host=10.0.2.1 port=5432 user=replicator" \
  --set synod.group_name=restored --set synod.seeds=10.0.2.1:7432,10.0.2.2:7432 \
  --cluster-set archive_command='pgbackrest --stanza=restored archive-push %p'
pg_ctl -D /data/r1 start        # 从归档恢复到目标时间点后 promote
psql -c "SELECT synod.bootstrap()"
# 其他成员从 r1 clone 并 join，与普通集群相同
```

- 备份用 `--clone-command` 恢复（与 `synod clone` 相同，`%p` 是数据目录），也可以事先用备份工具恢复到数据目录里，不给 `--clone-command`。
- 恢复目标用 `--target-time`、`--target-lsn`、`--target-name`、`--target-xid` 之一，或 `--target-latest`（恢复到归档末尾）；`--target-timeline` 默认 `latest`。不给时沿用备份工具写进 `postgresql.auto.conf` 的目标，没有就恢复到归档末尾。`recovery_target_action` 总是 `promote`（pgBackRest 默认是 pause）。
- 恢复目标写进 managed.conf，`postgresql.auto.conf` 里的目标移走。节点成为成员后控制器会重写 managed.conf，目标随之消失；否则它以后作为备库启动时，replay 会停在那个时间点。`recovery_target_*` 也不能设成集群设置，因为同样会让每个备库停在那里；它在 managed.conf 里被移除后不会显示为“待重启”。
- 旧成员的身份被清掉（Raft 日志、成员标记、rewind/reclone/滚动重启/补归档的记录），本节点的 `synod.*` 设置和 `--set` 写入 `postgresql.auto.conf`，`standby.signal` 换成 `recovery.signal`。
- 集群设置沿用旧集群的（备份里 managed.conf 的设置部分，其中 `restore_command` 是恢复时必需的），`--cluster-set` 在此基础上修改。`synod.bootstrap()` 新集群时带上 managed.conf 里这些设置（不能作为集群设置的除外），返回信息会写明保留了几个。普通的新数据目录没有 managed.conf，行为不变；从上游复制来的备用集群也会沿用上游的设置。
- 新集群默认会归档到旧集群的归档里。PostgreSQL 选新时间线时会避开归档里已有的时间线，但两个集群以后还会各自产生新的时间线，可能撞号。所以没有用 `--cluster-set` 换掉 `archive_command` 时，restore 会警告；`restore_command` 哪里都没有时也会警告。
- 新集群的 `synod.group_name` 要和旧集群不同，`synod.seeds` 指向新集群的成员，用 `--set` 给出。

实测（e2e `restore.sh`）：旧集群 pg1、pg2 开启归档并做基础备份，建表 t 写 1000 行，记下时间，然后删掉 t、建表 later。`synod restore` 把备份恢复到那个时间点：r5 恢复后 promote，t 有 1000 行，later 不存在；`synod.bootstrap()` 保留了 3 个集群设置，新集群归档到自己的归档里，managed.conf 里的恢复目标随即消失，没有成员显示待重启。pg6 从 r5 clone 并 join 后流复制正常，新集群健康；旧集群不受影响，仍有 later，也健康。

**待重启设置与滚动重启。** 需要重启才能生效的设置（例如 `max_connections`、`shared_buffers`）下发后，每个成员在心跳里带上自己 `pg_settings.pending_restart` 为真的设置名：`synod status` 在成员表下列出“pg2 needs a restart for: max_connections”，`synod.members()` 有 `pending_restart` 列。这只是提示，不算健康问题。

`SELECT synod.restart()`（或 `synod restart`，会等到全部完成）逐个重启有待生效设置的成员（`synod.restart(pending_only => false)` 重启全部数据成员），返回顺序，例如 `restarting pg2, then pg3, then pg1`；`synod.cancel_restart()` 停止，正在重启的那个仍会完成。

- 重启计划记在 Raft 复制的集群状态里（`BeginRestart`），顺序是备库按 id、主库最后。leader 在每个数据成员都在上报、每个备库都在流复制时才推进到下一个（`RestartNext`），所以同一时间只有一个成员在重启，前一个回来并重新流复制之前不会动下一个。
- 轮到备库时，它在 `pg_synod/restarted_for` 记下计划的 id 后关机，由 systemd（`Restart=always`）拉起；回来后控制器看到记录就上报 `RestartDone`，然后删掉记录。用本地记录而不是比较启动时间，不依赖各节点时钟一致；为更早的计划重启过的成员也不会被误算。
- 轮到主库时，leader 先 switchover 到一个正在流复制的备库，优先选已经重启过的；旧主库在 switchover 的降级中关机，这次关机同样记下计划 id，降级重启就算完成了这一步。只有一个数据成员时主库原地重启。
- 两个数据成员、strict 模式下，唯一的备库重启期间同步提交会等待它回来（通常几秒）；需要避免时可以临时切到 relaxed。被移除的成员会从计划里去掉。

实测（e2e `rolling-restart.sh`，三个数据成员 + witness）：下发 `max_connections = 150` 后三个成员都报告待重启；`synod.restart()` 依次重启 pg2、pg3，再 switchover 到 pg2 并重启 pg1，约 4 s 完成（测试中拉起成员的循环每秒检查一次）。之后三个成员都是 150，没有遗留的待重启设置，数据完整。

**权限。** 管理函数只允许超级用户执行。`synod.version()`、`local_status()`、`members()`、`cluster_status()`、`settings()` 授权给 `pg_monitor`。`last_commit_lsn()`、`wait_for_lsn()`、`wait_for_primary()`、`conninfo()` 授权给 PUBLIC，应用账号可以直接使用读一致性和连接串。

**mTLS。** `synod.tls_ca_file`、`synod.tls_cert_file`、`synod.tls_key_file` 三个都设置时，组通信端口只接受由该 CA 签发证书的客户端，节点间的 Raft、心跳、转发以及会话进程到本机的调用都走双向 TLS；三个都不设为明文，只设一部分会拒绝启动。相对路径相对于数据目录。证书需要包含成员地址的 SAN，并同时允许 serverAuth 和 clientAuth。`synod status -D` 从数据目录的配置读取这三个设置，也可以用 `--tls-ca`、`--tls-cert`、`--tls-key` 显式指定；`synod witness` 用同样的参数。

实测：mTLS 集群正常组建、故障转移；不带证书的明文客户端被拒绝（`synod status` 退出码 3）。

**集群密钥。** `synod.auth_secret_file` 指向一个密钥文件后，组通信端口上的每个调用都要证明调用方知道密钥，否则返回 `Unauthenticated`。节点间的 Raft、心跳、转发，会话进程到本机的调用，以及 synod 和 witness 的调用都包括在内。

- 证明方式：请求头 `synod-auth` 携带调用时的毫秒时间戳和用密钥对时间戳算出的 HMAC-SHA256，服务端用常数时间比较，并要求时间戳与本机时钟相差不超过 2 分钟。密钥本身不在网络上传输，被动监听拿不到它。
- 局限：没有 TLS 时，请求内容仍可被窃听，截获的请求在 2 分钟窗口内可以被重放。所以密钥只用于证明身份，生产环境建议与 mTLS 一起使用。
- 文件格式：每行一个密钥，至少 16 字节，空行和 `#` 开头的行被忽略。文件对其他用户不能有任何权限，组最多可读（至多 0640），与 PostgreSQL 对私钥文件的要求一致。相对路径相对于数据目录。文件放在数据目录里时，`synod clone` 用 pg_basebackup 复制数据目录会把它一起带到新成员。
- 轮换：用第一行的密钥签名，用任意一行的密钥都能验证，所以可以不停机轮换。先在所有成员（以及 witness 和 synod 用的文件）上把新密钥加为第二行，然后把新密钥移到第一行，最后删掉旧密钥；每一步之后对 PG 执行 `pg_reload_conf()`，对 witness 发送 SIGHUP。重载时文件不可用会保留原来的密钥并给出警告。从无到有地启用密钥也可以靠重载完成，但在所有成员都启用之前，未启用的成员会被已启用的成员拒绝。
- `synod status -D` 从数据目录的配置读取 `synod.auth_secret_file`，也可以用 `--auth-secret-file` 指定；`synod witness` 用同样的参数。

**拒绝不安全的监听。** 组通信端口不在回环地址上，又既没有 mTLS 也没有集群密钥时，能连到端口的人就能提交任意命令、接管集群，所以节点拒绝启动组通信（PG 日志中报错，worker 退出后由 postmaster 重试）。确实需要时可以显式设置 `synod.allow_insecure = on`；witness 对应 `--allow-insecure`。监听在 127.0.0.1 等回环地址上的单机测试不受影响。

HTTP 健康端点和 `/metrics` 是无认证的只读接口，会暴露成员、角色和复制延迟等拓扑信息。监控系统应该通过它们获取状态，不需要拿到集群密钥。需要保密时，可以用 HTTPS 和来源白名单收紧，见前文“HTTP 健康端点”。

实测（e2e `auth.sh`）：三个成员和 witness 用密钥组建集群，克隆出的成员自带密钥文件；不带密钥和带错误密钥的 `synod status` 都被拒绝（退出码 3）；在 0.0.0.0 上不带保护的 witness 拒绝启动；按上面的步骤轮换密钥后旧密钥被拒绝，之后主库崩溃仍能正常故障转移。

**逻辑复制槽故障转移（PG17+）。** `synod.failover_slots = on` 时，用 `failover = true` 创建的逻辑槽在故障转移后保留：

- 可被选为主库的备库（Online 的 Voter）：managed.conf 设置 `sync_replication_slots = on`、`hot_standby_feedback = on`，并在 primary_conninfo 中补上 `dbname`（取 `synod.database`；conninfo 已指定 dbname 或是 URI 时不补）。
- 主库：`synchronized_standby_slots` 列出逻辑 walsender 要等待的物理槽，让消费者拿到的 WAL 下一任主库一定有。选主取的是满足每个生效同步配置覆盖条件的集合中最领先者，所以每个配置有 k 个同步备库 flush 过的 WAL 是安全的，这和提交的保证相同。`synchronized_standby_slots` 会等待它列出的每个槽，因此已连接的同步备库够 k 个时只列这些，不够时列出整个同步集合（这时提交本来也在等待）；新主库不等待自己；降级时不等待。
- 旧主库重新入组后，本地还留着当主库时的同名逻辑槽（`failover = true`、`synced = false`，备库上无法创建这种槽）。它会阻止同步主库的同名槽，还会通过 hot_standby_feedback 拖住主库的 vacuum，控制器会把它删掉。
- 需要 `wal_level = logical`。关闭时这几个设置都不写入 managed.conf，也不参与比较；PG15/16 上开启只会给出警告。

实测（两个 PG18 数据节点 + witness）：槽同步到 pg2，位置与主库一致；硬杀 pg1 后 pg2 提升，槽仍在，消费者读到 pg1 宕机前已确认的提交；pg1 rewind 后重新入组，旧槽被删除，随后从 pg2 重新同步，位置一致。

**流控。** `synod.flow_control_lag` 大于 0 时，主库每个周期取当前同步配置中已连接备库的第 k 小回放延迟（字节）。超过阈值后，每个写过 WAL 的客户端事务在提交之后、客户端收到确认之前睡眠一段时间：延迟与超出比例成正比，超出一倍时达到 `synod.flow_control_max_delay`（默认 100 ms），每个周期向目标走一半，回到阈值以下后衰减到 0。已连接的同步备库不足 k 个时由同步复制负责，流控不介入。当前延迟见 `synod.local_status()` 的 `flow_control_delay_ms`。目的是限制故障转移时等 replay 的时间和 BEFORE 读的等待。

实测（pgbench，4 个客户端；pg2 用 `recovery_min_apply_delay = 3s` 制造回放积压；阈值 256 kB，上限 50 ms）：

| 场景 | TPS | 回放延迟 |
|---|---|---|
| pg2 正常回放 | 约 13900 | 0 |
| pg2 延迟回放，流控开 | 约 290 | 稳定在约 400 kB |
| 流控关 | 约 16000 | 涨到 61 MB |
| pg2 追上后 | 恢复正常 | 0，延迟 2 s 内回到 0 |

本地开发：

```bash
make pgtest           # 在 pgrx 启动的临时 PG18 中运行 #[pg_test]
make pgtest PG=pg15   # 指定其他已初始化的版本
make pg-check PG=pg17 # 某个版本上的 clippy、pg_test 与 extension-check
make matrix           # pg-check 依次跑 PG15、16、17、18（需先 cargo pgrx init 这四个版本）
make e2e PG=pg17      # tests/e2e 下的端到端测试，E2E="failover tls" 只跑指定的
```

**端到端测试。** `tests/e2e` 下每个脚本在临时目录里搭一个真实集群（几个 PG 实例、一个 witness，需要时再加一个模拟进程管理器的 supervisor 循环），覆盖一个场景，全部通过 `synod` 和 SQL 操作和检查：

| 脚本 | 场景 |
|---|---|
| `failover.sh` | 主库崩溃后的故障转移、libpq 路由写入不丢行、旧主重新入组、switchover、全部重启 |
| `relaxed.sh` | relaxed 模式下备库全失联时降级，恢复后回到同步 |
| `read-consistency.sh` | 备库上的 `BEFORE`/会话一致读 |
| `failover-slots.sh` | 逻辑槽故障转移（PG17 起；更早的版本只检查警告且不写入设置） |
| `reclone.sh` | 所需 WAL 已被回收的备库自动重新克隆 |
| `settings-zones.sh` | 集群设置与机房优先级、回切 |
| `standby-cluster.sh` | 备用集群：备用 leader 经上游的外部槽复制、成员级联复制，上游备库持有槽副本；`before` 一致读看到备用 leader 已收到的数据；备用 leader 宕机后不 promote 地换人；跟随上游的故障转移和新时间线；`synod promote-cluster` 后变成普通集群 |
| `admin-cli.sh` | synod 管理命令：设置、成员属性、维护模式、switch-over、滚动重启，以及用法错误、被拒绝、无法连接时的退出码 |
| `rolling-restart.sh` | 需要重启的集群设置在各成员显示为待重启；`synod.restart()` 先逐个重启备库，再 switchover 后重启旧主库；完成后设置全部生效、数据完整 |
| `maintenance.sh` | 维护模式：原地重启主库不换主，主库停机超过故障转移超时也不切换；恢复后照常故障转移 |
| `callbacks.sh` | 回调脚本和 `contrib/callbacks/vip.sh` 搬移 VIP（`ip` 命令用假脚本代替） |
| `flow-control.sh` | 备库回放落后时限流，滞后保持有界 |
| `tls.sh` | 组通信 mTLS 下的组建、故障转移、`synod` 用管理员证书访问，明文访问被拒 |
| `http-security.sh` | HTTP 端点只走 HTTPS（成员和 witness），白名单外的客户端得不到回答；`clone --target` 指向备库时仍从主库复制，WAL 预留在主库上 |
| `archive.sh` | 归档不可用时主库宕机：指标显示等待的段和槽保留的 WAL，`synod status` 报告归档停滞；备库保留未归档的 WAL，新主库补归档，基础备份加归档恢复出全部数据；成员按 `synod.clone_command` 从备份重新 clone，新成员用 `synod clone --clone-command` 从备份创建，都从归档追上 |
| `restore.sh` | `synod restore` 把备份恢复到误删之前的时间点，成为新集群：沿用旧集群的设置、换用自己的归档，恢复目标在 bootstrap 后消失，再加入一个成员；旧集群不受影响 |
| `auth.sh` | 集群密钥下的组建、克隆带上密钥文件、无密钥或错误密钥被拒、不安全监听被拒、在线轮换后故障转移 |

`lib.sh` 提供公共函数。端口从 `E2E_PORT_BASE`（默认 25400）起分配，测试依次运行。失败的测试保留工作目录（`E2E_KEEP=1` 时通过的也保留），并在失败步骤前后打印各节点日志的末尾。CI 的 `postgres` job 在 `make pg-check` 之后对同一版本执行 `make e2e`，失败时把工作目录作为 artifact 上传。

编写这些测试时发现并修复了一个选举问题：switchover 时旧主重启，Raft leader 往往也随之换人；心跳只发给 leader，新 leader 还没收到任何心跳，会把尚未上报的成员都当成失联，只凭旧主的上报就选举，结果在平局中选回旧主。现在新 leader 上任后的一个 `failover_timeout` 内，没听到心跳的成员按存活处理；switchover 的目标存活且可当选时，最多等一个 `failover_timeout` 让它上报，而不是只等 1 s 的选举宽限期。

**故障注入测试。** `tests/fault` 在 Linux 上以 root 运行（`make fault PG=pg18`，`FAULT="partition-primary"` 只跑指定的），在网络、时钟、进程和磁盘层面制造进程崩溃之外的故障：

- 拓扑：3 个成员、witness 和客户端各在一个网络命名空间里，经一个专用 hub 命名空间里的网桥互联，地址为 `10.231.0.N`。所有规则都在这些命名空间内部，不改宿主机的防火墙、路由和网卡。PostgreSQL 以 `FAULT_USER`（默认 nobody）运行，`make fault` 先把 PG（装好 pg_synod）和 synod 拷贝到 `FAULT_ROOT`（默认 `/opt/synod-fault`）。
- 故障：iptables 双向或单向切断两个节点之间的链路，或者把一个节点与其他成员全部隔开（客户端仍能连到它，就像少数派一侧的应用）；tc netem 制造丢包和延迟；SIGSTOP/SIGCONT 冻结整个 PG 服务器，PostgreSQL 的每个子进程都自成进程组，所以要逐个发信号；libfaketime 让一个成员的时钟变慢，或者只让墙上时钟跳变；把 `pg_wal` 放在一个 loop 挂载的小文件系统上并写满。
- 校验：写入程序经多主机连接串（`target_session_attrs=read-write`）不断插入递增的 id，每个事务单独提交，提交返回成功的记为已确认，失败或超时的记为结果未知。故障全部恢复、集群健康后检查：已确认的 id 全在主库上，没有从未写入过的 id，每个成员的行数与 id 之和都与主库一致。

| 场景 | 结果 |
|---|---|
| `partition-primary.sh` | 主库与其他成员隔开后约 14 s 选出新主库，旧主库在此之前已停止写入；恢复后旧主库 rewind 并重新入组 |
| `partition-standby.sh` | 一个同步备库被隔开，另一个备库凑足法定数，写入不停，不切换；恢复后追上，Raft leader 不变 |
| `asymmetric.sh` | 非传递分区：主库和一个备库互相不通，但都能连到其他成员；主库不来回切换，写入持续 |
| `lossy.sh` | 所有链路丢包 10%、延迟 30 ms ± 10 ms 持续一分钟：写入变慢但不中断 |
| `pause-primary.sh` | 冻结主库超过故障转移超时：约 11 s 选出新主库；旧主库醒来时租约已过期，立即隔离自己并重新入组 |
| `clock-slow-primary.sh` | 主库时钟慢 10%（在租约允许的漂移内）：隔开后，它比新主库 promote 早约 5 s 停止写入，不会出现两个主库 |
| `clock-very-slow-primary.sh` | 主库时钟只有 0.3 倍速，远超允许的漂移：它在新主库 promote 后又以主库身份维持了约 1.5 s。这在设计的保证范围之外，测试只报告时长；即便如此已确认的写入也不丢，因为提交需要同步备库确认，而同步备库已经跟随新主库 |
| `clock-jump.sh` | 备库的墙上时钟跳快 10 分钟：它的集群密钥证明超出 2 分钟的允许偏差，4 s 内掉出组通信，主库照常写入；时钟恢复后自动回来，Raft leader 和主库都不变 |
| `disk-full.sh` | 主库的 WAL 文件系统写满后崩溃，约 3 s 由备库接任；释放空间后旧主库以备库身份回来 |
| `archive-full.sh` | 归档所在的文件系统写满，主库在持续写入中切换了 16 个段、各成员做了 checkpoint，然后主库被隔开：新主库把旧时间线上未归档的段交给 archiver，空间释放后全部归档；基础备份加归档恢复出全部已确认写入 |
| `nemesis.sh` | 随机故障长跑（`FAULT_DURATION` 默认 300 s，`FAULT_SEED` 复现）：隔离、切断链路、丢包、冻结、崩溃轮流出现，每次 5 到 20 s，之间恢复 5 到 15 s。一次运行 14 轮故障、20312 条已确认写入，没有丢失，所有成员一致 |

故障测试发现并修复了 rewind 后卡死的问题：旧主库在持续写入时被 rewind，复制过来的 WAL 不够让它达到一致状态，必须从新主库接收 WAL；但它的 managed.conf 还是当主库时的（没有 `primary_conninfo`），而 pg_synod worker 要等到一致状态才启动，于是节点永远停在“等待 WAL”。现在控制器在请求 rewind、关机之前先把跟随新主库的配置写好（preflight 保留 `pg_synod/` 目录），rewind 后服务器能直接流复制到一致状态，worker 随后接管。e2e 没有遇到，是因为那里 rewind 时没有持续写入。

还发现一个可用性问题：被隔开的成员一直选举失败，Raft 任期越涨越高（实测从 1 涨到 13），恢复连通后它凭更高的任期把健康的 leader 拉下台；新一轮选举期间主库的租约没能续上，主库隔离自己，引发了一次不必要的故障转移。现在 Raft 开启了 pre-vote（openraft 的 `enable_pre_vote`，网络层早已实现 `PreVote` RPC）：成员先询问其他成员是否会投票给它，确认能赢才增加任期，所以被隔开的成员回来时不会扰动集群。

在 PG15 到 18 上补跑故障测试时又发现：被隔开的主库隔离自己、关机时，pg_synod worker 要先关闭 Raft 节点，而 gRPC 服务端的优雅关闭会等所有连接结束；被分区隔开的对端收不到 GOAWAY，连接永远不会结束，于是 worker 不退出，PostgreSQL 一直停在“正在关闭”。现在服务端的优雅关闭最多等 2 s，之后直接关闭连接；worker 关闭 Raft 节点的总时间也限制在 15 s（redb 每次写入都已持久化，提前退出是安全的）。

版本覆盖：在 Linux（AlmaLinux 10）上，PG15、16、17、18 的 `make pg-check`（clippy、17 个 pg_test、extension-check）和全部 16 个 e2e 场景都通过；11 个故障场景在 PG16、17、18 上全部通过。PG15 上两个需要伪造单调时钟的场景（`clock-slow-primary`、`clock-very-slow-primary`）会被跳过：在 libfaketime 下，即使速率设为 1.0，PG15 的主库被隔开后也不会隔离自己，而同样的场景在 16 到 18 上通过，PG15 不用 libfaketime 时（`partition-primary`、`nemesis`）也正常隔离，所以这是 libfaketime 与 PG15 的组合问题，原因没有查明；只伪造墙上时钟的 `clock-jump` 在 PG15 上正常。

e2e 的 auth 场景还暴露了一个时机相关的问题：主库被立即杀掉时，备库可能只收到一条 WAL 记录的前半段（实测两个备库都停在 0/4002000 的页边界上）。胜者在 promote 之前要等 replay 追上收到的位置，而那半条记录永远补不齐，于是一直不 promote；30 s 后新的任期接替，新胜者又卡在同样的地方。现在 pg_synod 观察 replay 是否在推进：wal_receiver 已停止、replay 位置 2 s 没有变化时（`replay_stalled`），剩下的部分视为不完整的尾部，直接 promote，PostgreSQL 在结束恢复时会丢弃它。

**CI 与版本矩阵。** `.github/workflows/ci.yml` 有两个 job：`rust`（buf lint、rustfmt、workspace 的 clippy 和测试）和 `postgres`（PG15 到 18 各一个，执行 `make pg-check` 和 `make e2e`）。pgrx 编译的 PG 用 actions/cache 缓存。仓库目前还没有远程，工作流还没有在 GitHub 上实际运行过，本机也没有 Docker，所以 Linux 上的构建尚未验证；这四个版本的矩阵已在 macOS 上本地跑通（`make matrix`）。

版本相关的功能也在真实集群上分别验证过：PG17 上逻辑槽故障转移的完整流程（同步、持久化、故障转移后保留、旧主库重新入组后清理残留槽并重新同步）与 PG18 一致；PG16 上开启 `synod.failover_slots` 只给出警告，不写入它不认识的设置，故障转移和 rewind 后重新入组正常。

macOS 注意：如果 PATH 中 Homebrew 的 GNU binutils（`ar`、`ranlib`）排在 `/usr/bin` 之前，`cargo pgrx init` 编译 PG 时会在链接阶段报 "64-bit mach-o not 8-byte aligned"，需要在执行 init 时把 binutils 移出 PATH。本机没有 ICU 时需加 `--configure-flag=--without-icu`。

## 9. Raft 节点（`crates/consensus`）

基于 openraft 0.10.2（MSRV 1.88），不依赖 PG，可以单独测试。

| 模块 | 内容 |
|---|---|
| `store.rs` | 一个 redb 数据库同时存放 Raft 日志、vote、committed 和状态机（`ClusterState` + 最近快照）；每次写入都是一个 fsync 后才返回的事务；快照安装时状态与快照在同一事务中替换。首次打开时记录 node_id，之后用其他 id 打开会被拒绝，防止 pg_basebackup 复制出的数据目录与原节点共用 Raft 身份；同时记录存储格式版本（第 10 节） |
| `codec.rs` | 编码分层：openraft 自身的结构用 postcard，pg_synod 的类型（`Command`、`ClusterState`）以 JSON 嵌入其中，见第 10 节 |
| `http.rs` | HTTP 健康端点：一个连接处理一个请求，只支持 GET 和 HEAD，见第 8 节。`HttpSecurity` 可选 HTTPS（tokio-rustls，与 tonic 共用 rustls 和 ring）和来源白名单 `AllowList` |
| `metrics.rs` | `/metrics` 的 Prometheus 指标；嵌入方通过 `NodeConfig.extra_metrics`（`MetricsProbe`）追加自己的指标 |
| `transport.rs` | `Transport`：明文或双向 TLS，可附加集群密钥；统一构造服务端 TLS 配置、到成员的 `Endpoint`，以及在每个调用上附加和校验密钥证明的拦截器。`ClusterSecret` 读取并检查密钥文件，重载时所有通道和服务端共享同一份密钥 |
| `network.rs` | 出站 `raft.v1` RPC：AppendEntries、Vote、PreVote、FullSnapshot、TransferLeader；openraft 消息以 postcard 编码放进 payload；连接惰性建立，按 `RPCOption` 设置超时，连接失败报告为 Unreachable 以便 openraft 退避 |
| `server.rs` | 入站 `raft.v1.RaftService`（校验协议版本和目标节点 ID）、`synod.v1.AdminService`、`synod.v1.NodeService`（Heartbeat、Propose、GetCommitPosition） |
| `node.rs` | `SynodNode`：启动存储、Raft 与 gRPC 服务；`bootstrap`、`propose`、`add_member`、`remove_member`、`set_role`、`set_local_status`、`lease_valid`；非 leader 收到写请求时转发给 leader，leader 未知时重试 10 秒。到其他成员的 gRPC channel 按地址缓存复用，避免每次调用都做 TCP 和 TLS 握手。`NodeConfig.commit_probe` 由嵌入方提供主库的提交位置 |
| `liveness.rs` | 心跳、主库租约与 leader 职责，见下文 |

成员变更同时维护两份成员关系：`ClusterState.members`（PG 层角色）与 openraft membership（谁参与投票）。Voter 和 Witness 是 Raft 投票成员，Learner 只接收日志。加成员时先按状态机规则预检，再 `add_learner`（阻塞到追上日志），然后提交 `AddMember`，失败时回滚 Raft 成员；投票角色再提升为 voter。

**心跳与租约。** 每个成员每 500 ms 把 PG 状态发给 leader。发送方是主库、且没有进行中的主库更替时，leader 先用一轮 ReadIndex 确认自己仍是 leader，再续租；主库以自己发出心跳的时刻起算租约（默认 3 s）。新任主库在每个任期开始时有一个租约时长的宽限期。

**leader 职责**（每 200 ms，换 leader 后计时全部重来）：

- 主库健康心跳中断超过 `failover_timeout`（默认 5 s，≥ 租约 + 漂移余量）时，发起 `BeginFailover`；
- 收集阶段一旦可以决定，等所有存活的数据节点上报或宽限期过后提交 `Elect`；
- Promoting 或切换的 Draining 阶段超过 30 s 未完成时，以新任期接替。

GetStatus 由 leader 回答成员心跳状态；其他节点会转发给 leader，失败时用本地状态回答。

数据文件：`$PGDATA/pg_synod/raft.redb`。默认 Raft 参数：心跳 200 ms，选举超时 1–2 s，每 500 条日志做一次快照。

测试：
- openraft 自带的存储一致性测试套件（`Suite::test_all`）跑在 redb 存储上；
- 三节点集成测试走真实 gRPC：引导后制造日志并确认 leader 已清理日志，让新成员只能靠 FullSnapshot 追上；经 follower 加成员（转发）；follower 写入；确定性拒绝；停掉 leader 后重新选主并继续提交；旧 leader 从磁盘重启，状态仍在并追上缺失的写入；
- 故障转移测试（不启动 PG，用 `set_local_status` 模拟数据库状态）：主库持续续租；心跳停止后发起故障转移、旧主库租约失效、上报后选主、新主库取得租约；提交位置由备库转发给持有租约的主库，更替期间不可用，新主库就任后由它回答；各角色的 HTTP 健康检查（含 `?lag=`、HEAD、错误请求、数据库状态消失）与 `/metrics`（leader 报告各成员心跳，嵌入方指标追加在后），以及故障转移中 `/primary` 跟随新主库；主库在次选 zone 时到期自动回切（未开启回切时不动）；Promoting 卡住时由新任期接替；宽松模式下降级与恢复；
- 滚动升级测试（用 `NodeConfig.software_level` 模拟新旧版本）：逐个重启成员到新版本，集群级别不变；最后一个升级后 leader 提升级别；之后旧版本既不能重启也不能加入；
- 存储格式测试：新文件写入格式版本，较新的格式和没有版本的旧文件被拒绝；
- mTLS 测试（rcgen 现场生成 CA 与证书）：成员之间经 TLS 复制、转发与加成员；明文客户端、不带证书的客户端、其他 CA 签发证书的客户端均被拒绝；
- HTTP 安全测试：rcgen 生成证书后经 HTTPS 访问健康端点，明文请求得不到回答；白名单外的地址连接被直接关闭；证书与私钥不匹配时拒绝配置。单元测试覆盖白名单的地址和网段匹配（含 IPv4 映射的 IPv6 地址）与解析错误；
- 集群密钥测试：成员之间带证明复制、转发与加成员；无证明、错误密钥被拒；在线轮换（先两个都接受、再只接受新密钥）后成员之间仍能通信；非回环地址上无保护的节点拒绝启动，加密钥或显式允许后可以启动。单元测试覆盖证明的格式、时间窗口、篡改时间戳、轮换和文件权限检查；
- pg_test 在 PG 内调用 `synod.bootstrap()` 组成单节点集群（控制器循环同时运行）。

## 10. 升级与兼容

滚动升级要求新旧版本的成员能在同一个集群里共存：读得懂对方写的 Raft 日志、快照和消息，且旧版本永远不会遇到自己解不开的数据。

**编码分层。** openraft 自身的结构（日志 ID、投票、成员关系、日志条目外框）用 postcard 编码，它们只随 openraft 版本变化，而 openraft 固定为 `=0.10.2`。pg_synod 自己的类型（`Command`、`ClusterState`）以 JSON 字节嵌入其中（`codec::json_bytes`），NodeService.Propose 转发的命令也是 JSON。JSON 带字段名：缺少的字段取默认值（读旧版本写的数据），多出的字段被忽略（读新版本写的数据）。

**开发规则。**

- 新增字段必须 `#[serde(default)]`（或在结构体上声明），旧数据才能读。
- 不得改名、改类型，也不得删除没有默认值的字段。
- 新增命令，或给已有数据赋予新含义，都要提升 `cluster::LEVEL`，并在 `Command::min_level()` 里给新命令标上新级别。这个 match 是穷举的，新增命令时编译器会强制作者做出决定。
- `crates/cluster/tests/fixtures/level1/` 冻结了 level 1 的集群状态和每一种命令（`tests/compat.rs`）。以后每个版本都必须读得出，且含义不变。提升级别时为新级别增加一份 fixture，已发布级别的 fixture 不再重新生成。

**存储格式。** `raft.redb` 记录格式版本（`store::STORAGE_FORMAT`，当前为 1）。较新的格式拒绝打开并说明原因，较旧的格式在打开时迁移；没有格式版本的文件来自版本化之前的开发版，会被拒绝，需要删除后重新入组。

**协议版本。** 消息里的 protocol_version 描述的是消息帧格式；接收方接受从 `MIN_PROTOCOL_VERSION` 到 `PROTOCOL_VERSION` 的整个区间，所以将来提升协议版本的发行版仍能与上一版通信。功能上的差异不靠协议版本区分，而是由功能级别协商。

**功能级别。** 每个成员记录自己的软件支持的级别（`Member.level`，入组时写入，升级重启后由成员自己用 `ReportLevel` 更新），集群记录当前级别（`ClusterState.level`）：

- 全体成员都支持更高级别后，Raft leader 自动提交 `RaiseLevel`；
- 需要更高级别的命令，在 leader 写入日志之前就被拒绝（状态机里也会再检查一遍），所以仍在旧版本上的成员永远不会读到解不开的条目；
- 级别只升不降：提升之后，低版本的程序拒绝启动，也不能加入。所以在最后一个成员升级之前，都可以回退到旧版本。

`synod status` 显示集群级别，升级进行中会列出已经在新版本上的成员；`synod.cluster_status()` 和 `synod.members()` 也带 level 列。

**扩展 SQL 的版本。** 扩展版本即 workspace 的版本（当前 0.1.0，第一个格式稳定的版本）。每个版本 pgrx 生成的 SQL 冻结在 `crates/pg_synod/sql/frozen/pg_synod--<版本>.sql`。版本之间的升级脚本放在 `crates/pg_synod/sql/pg_synod--<旧>--<新>.sql`，`cargo pgrx install` 会把它们一并安装。`make extension-check`（包含在 `make check` 中）在临时 PG 里比较数据库目录：函数签名、返回类型、默认值、易变性、严格性、并行安全性、权限、扩展成员对象和 schema 权限。它检查两件事：

- 当前代码生成的 SQL 与当前版本的冻结副本一致。改了 SQL 却没有升版本，这一步会失败并给出 diff。
- 每个更早的冻结版本经 `ALTER EXTENSION pg_synod UPDATE` 升级后，结果与全新安装完全一致。缺少升级路径、漏了权限、默认值不同，都会失败。

改 SQL 的流程：

1. 提高 Cargo.toml 的 version；
2. 编写 `pg_synod--<旧>--<新>.sql`：签名和返回类型不变时用 `CREATE OR REPLACE FUNCTION`；参数类型或 OUT 列变化时先 DROP 再 CREATE，并按“权限”一节重新授权。新函数默认对 PUBLIC 可执行，所以管理函数要 `REVOKE`。
3. `make schema-freeze` 冻结新版本的 SQL；这个版本发布之前，每次改 SQL 后都要重新冻结。
4. `make extension-check`。

删除 SQL 函数时，新库文件仍要保留它的 C 符号：检查需要用新库文件安装旧版本，真实升级时 `ALTER EXTENSION UPDATE` 之前旧函数也还在目录里。

这套检查已经用一次不提交的实验验证过：改 SQL 不升版本、升版本不写脚本、脚本漏了 `REVOKE`，三种情况都会失败；补上 `REVOKE` 后通过。

**滚动升级步骤**（每个成员都需要重启 PG，因为扩展通过 shared_preload_libraries 加载）：

1. 逐个升级备库和 witness：安装新版本，重启，等它重新流复制（`synod status` 健康）；
2. `synod.switchover(...)` 把主库切到已升级的成员；
3. 升级旧主库；
4. 最后一个成员升级后，leader 自动提升集群级别；
5. 在主库上执行 `ALTER EXTENSION pg_synod UPDATE`，目录变更经流复制到达备库。在此之前，返回类型变了的函数可能报错。主库的 pg_synod 进程发现 SQL 版本落后于库文件时，会在日志里提醒一次。

**发版。** 版本以 tag `v<版本>` 发布，推送 tag 会触发 `.github/workflows/release.yml`：

1. **检查。** tag 必须与 Cargo.toml 的版本一致，该版本必须有冻结的 SQL，`scripts/freeze-check.sh` 必须通过。
2. **打包。** 在 EL8 容器（`packaging/build.Dockerfile`，glibc 2.28）里为 PostgreSQL 15–18 各构建 x86_64 和 aarch64 两个包（`scripts/package.sh`）。每个包都在对应大版本的官方 postgres 镜像里安装并加载一次，以确认它在构建发行版之外也能用。
3. **镜像。** 用这些包构建 amd64/arm64 镜像（`packaging/docker/`），用 `tests/docker/run.sh` 测一遍集群，然后推送到 `ghcr.io/infraflows/pg_synod`。
4. **发布。** 把包和 `SHA256SUMS` 发布为 GitHub Release。

手动运行这个工作流（workflow_dispatch）时只构建和测试，不发布。

发布即冻结。`freeze-check` 拿每个发布 tag 与当前代码比较：tag 里 `crates/pg_synod/sql/` 下的冻结 SQL 和升级脚本、`crates/cluster/tests/fixtures/` 下各级别的 fixture，必须逐字节不变；只允许新增文件。CI 和 `make check` 都会运行这项检查。已发布的版本，`make schema-freeze` 会拒绝重新冻结。所以 0.1.0 发布之后：

- 改 SQL 必须走上文的流程：新版本、升级脚本、新的冻结文件；
- 新增 Raft 命令，或给已有数据赋予新含义，必须提升 `cluster::LEVEL` 并增加新级别的 fixture；
- 兼容测试从这时起开始保护已发布的格式。

**尚未完成。**

- 发版检查：用上一个发行版的 tag 构建旧二进制，与新版本组成混合集群，跑一遍故障转移和切换。这一步要等有了第一个发行版之后才能进行。

## 11. 路线

| 阶段 | 内容 |
|---|---|
| 已完成 | Raft 元数据、自动故障转移、quorum sync 自动维护、宽松同步模式、switchover、preflight、clone、status、在线增删成员、Learner/Witness、mTLS、读一致性（BEFORE、读己之写）、逻辑槽故障转移（PG17+）、流控、HTTP 健康端点、libpq 路由、Prometheus 指标、自动重新入组（rewind、重新 clone）、集群级设置下发、多机房 zone 优先级与自动回切、编码版本化与功能级别协商、扩展 SQL 升级脚本与检查、回调与 VIP、集群密钥认证与拒绝不安全监听、HTTP 端点 HTTPS 与来源白名单、故障注入测试、维护模式、待重启设置与滚动重启、synod 管理命令、备用集群（跨地域容灾）、WAL 归档跨故障转移不断档、从备份重建成员、归档监控、从备份恢复出新集群（时间点恢复）、0.1.0 发布（二进制包、Docker 镜像、格式冻结） |
| 下一步 | 混合版本发版检查（有了第一个发行版之后） |
| 之后 | K8s Operator |
