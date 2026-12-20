# pg_synod

PostgreSQL 内置高可用集群扩展，用 Rust 实现。目标与 MySQL Group Replication 的单主模式相当，用于取代 Patroni + etcd。

- 控制面：内嵌 Raft，管理成员、主库任期与同步配置
- 数据面：PG 原生物理流复制，加上自动维护的 quorum 同步提交
- 故障转移：冻结 → 收集 → 选主 → 提升，保证 RPO = 0；可选宽松模式，无备库时降级为异步
- 接入：与 Patroni 兼容的角色变化回调（`contrib/` 里有 VIP 脚本和 keepalived 示例）；Patroni 同名的 HTTP 健康端点供 HAProxy 使用，`/metrics` 提供 Prometheus 指标；`synod conninfo` 生成多主机 libpq 连接串
- 运维：集群级 GUC 下发（各节点用 PG 自己校验后写入）；多机房 zone 优先级与自动回切；维护模式（暂停自动故障转移，原地重启主库不换主）；待重启设置提示与滚动重启；备用集群（跨地域容灾，整体提升；上游槽跨故障转移保留，支持一致读）
- 升级：日志与状态以可演进的编码存储，功能级别在全员升级后自动提升，支持滚动升级
- 自动重新入组：分叉时 pg_rewind，WAL 已回收或 rewind 失败时安全地重新 clone，可配置为从备份工具（pgBackRest、WAL-G 等）恢复
- 归档：故障转移不让 WAL 归档断档（备库保留未归档的 WAL，新主库补归档），备库可从归档追赶；归档停滞有指标和状态告警；`synod restore` 从备份做时间点恢复，成为新集群
- 安全：成员间双向 TLS，集群密钥认证每个组通信调用（可在线轮换），无保护的端口不在回环地址上时拒绝启动，HTTP 端点可选 HTTPS 和来源白名单；备库读一致性（BEFORE、读己之写）；PG17+ 逻辑复制槽故障转移；按同步备库回放延迟流控

支持 PostgreSQL 15–18。

## 安装

- **二进制包**：[GitHub Releases](https://github.com/infraflows/pg_synod/releases) 为每个 PostgreSQL 大版本提供 Linux x86_64 和 aarch64 的包，要求 glibc 2.28 或更新（EL 8 及以上）。包里有扩展、`synod` 和 `install.sh`。
- **Docker 镜像**：`ghcr.io/infraflows/pg_synod:pg18`（amd64、arm64），以官方 postgres 镜像为基础。用法见 [docs/docker.md](docs/docker.md)。

从零搭一个集群见 [docs/getting-started.md](docs/getting-started.md)：安装、配置、systemd、引导、加成员，以及故障转移演练。设计见 [docs/design.md](docs/design.md)。

## 开发

依赖：Rust 1.96（见 `rust-toolchain.toml`）、buf、`cargo-pgrx 0.19.5`（`cargo install --locked cargo-pgrx --version 0.19.5`，再 `cargo pgrx init --pg18 download`；跑 `make matrix` 还要初始化 pg15、pg16、pg17）。CI 见 `.github/workflows/ci.yml`。

```bash
make check   # buf lint + clippy + 全部测试（含 pg_synod 的 pg_test）+ extension-check
make pgtest  # 只跑 pg_synod 的 pg_test，默认 PG18，可用 PG=pg15 指定版本
make matrix  # 在 PG15、16、17、18 上依次跑 clippy、pg_test 和 extension-check
make e2e PG=pg17                 # 在真实集群上跑 tests/e2e 下的全部端到端测试
make e2e PG=pg18 E2E="failover tls"  # 只跑指定的几个
make fault PG=pg18               # 故障注入测试：网络分区、丢包、冻结、时钟漂移、磁盘写满（Linux，root）
make proto   # 修改 proto/ 后重新生成 crates/protocol
make schema-freeze    # 升版本或改扩展 SQL 后冻结当前版本的 SQL
make extension-check  # 扩展 SQL 与冻结副本一致，旧版本经升级脚本得到与全新安装相同的结果
make freeze-check     # 已发布版本冻结的 SQL、升级脚本和数据 fixture 未被改动
make package PG=pg18  # 在 EL8 容器里构建发行包到 dist/（Linux，需要 Docker）
make image docker-test PG=pg18  # 用 dist/ 里的包构建镜像，用 compose 示例测一遍集群（root）
```

发版流程见 [docs/design.md](docs/design.md) 第 10 节：推送 tag `v<版本>`，由 `.github/workflows/release.yml` 构建、测试并发布二进制包和镜像。

| 目录 | 说明 |
|---|---|
| `proto/` | protobuf 定义，用 buf 生成代码 |
| `crates/cluster` | 纯逻辑核心，不依赖 PG，附确定性仿真测试 |
| `crates/consensus` | Raft 节点：openraft + redb + tonic，复制集群状态 |
| `crates/protocol` | 生成的 prost/tonic 代码，以及与 cluster 类型的转换 |
| `crates/pg_synod` | pgrx 扩展：设置、共享内存、后台进程（运行 Raft 节点）、SQL API |
| `conf` | pg_synod 写出的 `managed.conf` 样例（主库、备库），由测试保证与代码一致 |
| `contrib` | 回调示例（VIP）与 keepalived 配置 |
| `scripts` | 扩展 SQL 的版本与升级检查、冻结检查、打包脚本 |
| `packaging` | 发行包的构建环境、`install.sh`，以及 Docker 镜像（`packaging/docker/`） |
| `tests` | `e2e`（真实集群）、`fault`（故障注入）、`docker`（镜像） |
| `bin/synod` | 命令行工具：`preflight`（pg_rewind、重新 clone）、`clone`（创建新成员）、`status`（集群状态与健康检查）、`conninfo`（多主机连接串）、`witness`（仲裁节点），以及管理命令 `switch-over`、`pause`/`resume`、`restart`、`set`/`reset`、`set-role`、`set-zone` 等 |

## 许可证

MIT 或 Apache-2.0，二选一，见 [LICENSE-MIT](LICENSE-MIT) 和 [LICENSE-APACHE](LICENSE-APACHE)。
