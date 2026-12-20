# 入门：从零搭建一个高可用集群

这篇文档带你在几台 Linux 主机上从零搭一个 pg_synod 集群：安装、配置、systemd、引导、clone 新成员、加入集群，最后亲手验证一次故障转移。

文中的命令以 AlmaLinux / Rocky / RHEL 10 和 PGDG 的 PostgreSQL 18 为例。两种拓扑都在这个环境里照着本文从头到尾走过一遍（用运行 systemd 的容器模拟各主机，没有覆盖 SELinux enforcing），文中的耗时都是当时的实测。其他发行版和 PostgreSQL 15–17 的做法相同，只是包名和路径不同。设计细节和全部参数见 [design.md](design.md)。

## 0. 规划

pg_synod 用 Raft 做决策：选主、改同步配置等都要过半数成员同意。成员数应当是奇数，常见的两种拓扑：

| 拓扑 | 成员 | 能容忍 | 适合 |
|---|---|---|---|
| **A：三个数据节点（推荐）** | pg1、pg2、pg3 | 任意 1 个成员故障 | 一般情况 |
| **B：两个数据节点 + witness** | pg1、pg2、witness | 任意 1 个成员故障 | 只有两台数据库主机，或两个机房各放一台、witness 放在第三处 |

witness 是只投票、不运行 PostgreSQL 的成员，对机器的要求很低。它只是凑出奇数票，所以三个数据节点时不要再加：四票要三票才过半，能容忍的故障仍然只有一个，反而多了一台要维护的机器。

本文按下面的地址写。走拓扑 A 时跳过第 3 节；走拓扑 B 时跳过第 4 节里的 pg3。

| 主机 | 地址 | 角色 | 节点 ID | 名字 |
|---|---|---|---|---|
| pg1 | 10.0.0.1 | 数据节点（初始主库） | 1 | pg1 |
| pg2 | 10.0.0.2 | 数据节点 | 2 | pg2 |
| pg3 | 10.0.0.3 | 数据节点（拓扑 A） | 3 | pg3 |
| witness | 10.0.0.9 | witness（拓扑 B） | 9 | witness |

每个成员用三个端口：

| 端口 | 用途 |
|---|---|
| 5432 | PostgreSQL（witness 没有） |
| 7432 | 组通信：Raft、心跳、管理命令。成员之间必须互通，`synod` 命令也连这个端口 |
| 8008 | HTTP 健康检查和 `/metrics`，给负载均衡和监控用，可选 |

几条约束：

- 节点 ID 在集群内唯一，**永不复用**，成员被移除后也不能再用。
- 名字只能用小写字母、数字和下划线，以字母开头。它同时是复制的 `application_name` 和复制槽名的一部分。
- 所有数据节点的 PostgreSQL 大版本、pg_synod 版本要一致。
- 各主机时钟要同步（chrony 或 ntpd）。集群密钥认证要求调用方和服务端的时钟相差不超过 2 分钟。

## 1. 安装

### 1.1 PostgreSQL

每台数据节点都装 PGDG 的 PostgreSQL 18：

```bash
dnf install -y https://download.postgresql.org/pub/repos/yum/reporpms/EL-10-x86_64/pgdg-redhat-repo-latest.noarch.rpm
dnf install -y postgresql18-server
```

EL 8、9 上要先执行 `dnf -qy module disable postgresql`，并把上面地址里的 `EL-10` 换成对应版本。PGDG 的包会创建 `postgres` 用户，数据目录是 `/var/lib/pgsql/18/data`，服务名是 `postgresql-18`。

witness 主机不需要 PostgreSQL。

### 1.2 安装 pg_synod 和 synod

[GitHub Releases](https://github.com/infraflows/pg_synod/releases) 为每个 PostgreSQL 大版本提供一个二进制包，包括 Linux x86_64 和 aarch64，需要 glibc 2.28 或更新版本（EL 8 及以上）。包里有扩展（`pg_synod.so`、control 文件和 SQL 脚本）、命令行工具 `synod` 和安装脚本。在每台数据节点上以 root 执行：

```bash
VERSION=0.1.0
PKG=pg_synod-$VERSION-pg18-linux-$(uname -m)
curl -LO https://github.com/infraflows/pg_synod/releases/download/v$VERSION/$PKG.tar.gz
curl -LO https://github.com/infraflows/pg_synod/releases/download/v$VERSION/SHA256SUMS
sha256sum --ignore-missing -c SHA256SUMS
tar -xzf $PKG.tar.gz
$PKG/install.sh
```

`install.sh` 用 `/usr/pgsql-18/bin/pg_config` 找到扩展目录，确认版本是 18，然后把扩展装进去，把 `synod` 装到 `/usr/local/bin`。路径不同时用 `--pg-config` 指定，选项见包里的 README。witness 主机不需要 PostgreSQL，拷贝任意一个包里的 `bin/synod` 即可：

```bash
install -m 755 $PKG/bin/synod /usr/local/bin/synod
```

**从源码编译。** 在有 Docker 的 Linux 机器上，在源码目录执行 `make package PG=pg18`，会在 EL8 容器里构建出与发行版相同的包，放在 `dist/`。也可以直接在一台与数据节点相同发行版、装了相同 PostgreSQL 的机器上编译。编译机需要 PostgreSQL 开发包、C 编译器和 libclang：

```bash
# postgresql18-devel 的部分依赖在 CRB 仓库里
dnf install -y dnf-plugins-core && dnf config-manager --set-enabled crb
dnf install -y postgresql18-devel gcc clang git
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
. "$HOME/.cargo/env"
cargo install --locked cargo-pgrx --version 0.19.5
cargo pgrx init --pg18 /usr/pgsql-18/bin/pg_config
# 在源码目录中；rust-toolchain.toml 会让 rustup 自动装上对应的 Rust 版本
cargo build --release -p synod
(cd crates/pg_synod && cargo pgrx package --pg-config /usr/pgsql-18/bin/pg_config)
```

扩展在 `target/release/pg_synod-pg18/usr/pgsql-18/` 下，即 `lib/pg_synod.so` 和 `share/extension/pg_synod*`；命令行工具是 `target/release/synod`。把这几个文件拷到各主机，用 `install` 逐个装进 `pg_config --pkglibdir`、`pg_config --sharedir` 下的 `extension/` 和 `/usr/local/bin`。不要把 `pg_synod-pg18` 整个目录树解压到 `/`：那样会把 `/`、`/usr` 等已有目录的属主和权限改成编译机上的。

EL 上 sudo 的 `secure_path` 不含 `/usr/local/bin`，所以下文以 `postgres` 身份运行 synod 时写全路径；只连集群的命令（`synod status`、`synod conninfo` 和管理命令）直接以 root 运行即可。

### 1.3 集群密钥

组通信端口能提交任意集群命令，所以监听在非回环地址上时，pg_synod 要求至少开启集群密钥或 mTLS 之一，否则拒绝启动。这里用集群密钥：生成一次，所有成员共用同一个文件。

```bash
openssl rand -hex 32 > cluster.secret
```

拷到每台主机的 `/etc/synod/cluster.secret`，包括 witness。文件对其他用户不能有任何权限：

```bash
# 数据节点
install -d -m 755 /etc/synod
install -m 640 -o root -g postgres cluster.secret /etc/synod/cluster.secret
# witness（先建运行它的用户）
useradd --system --home-dir /var/lib/synod-witness --shell /sbin/nologin synod
install -d -m 755 /etc/synod
install -m 640 -o root -g synod cluster.secret /etc/synod/cluster.secret
```

密钥只证明调用方身份，不加密流量。生产环境建议再加上成员间的 mTLS，见 design.md 第 8 节的“mTLS”和“集群密钥”（也包括不停机轮换密钥的步骤）。

### 1.4 复制用户的密码文件

成员之间用 `replicator` 用户复制数据，pg_rewind 和重新 clone 也用它。每台数据节点上，给 `postgres` 用户准备密码文件（把 `change-me` 换成你的密码，下一节创建用户时用同一个）：

```bash
echo '*:5432:*:replicator:change-me' > /var/lib/pgsql/.pgpass
chown postgres:postgres /var/lib/pgsql/.pgpass
chmod 600 /var/lib/pgsql/.pgpass
```

### 1.5 systemd

pg_synod 降级旧主库、执行 pg_rewind、重新 clone 时，都是先让 PostgreSQL 关机，再由 systemd 拉起，并在启动前运行 `synod preflight` 完成实际工作。所以每台数据节点都要给 PostgreSQL 服务加一个 drop-in：

```bash
mkdir -p /etc/systemd/system/postgresql-18.service.d
cat > /etc/systemd/system/postgresql-18.service.d/synod.conf <<'EOF'
[Service]
ExecStartPre=/usr/local/bin/synod preflight -D ${PGDATA} --pg-rewind /usr/pgsql-18/bin/pg_rewind --pg-basebackup /usr/pgsql-18/bin/pg_basebackup
Restart=always
RestartSec=5s
EOF
systemctl daemon-reload
```

- `ExecStartPre` 在 PGDG 自带的数据目录检查之后运行。没有待办的工作时，它什么也不做。
- `Restart=always`：pg_synod 主动关机时（例如旧主库要 rewind）PostgreSQL 正常退出，PGDG 自带的 `Restart=on-failure` 不会拉起它，所以要改成 `always`。`systemctl stop` 不受影响，停下的服务不会被拉起。
- PGDG 的 unit 设置了 `TimeoutStartSec=infinity`，所以重新 clone 一个大库时，`ExecStartPre` 不会因超时被杀掉。用其他 unit 时要自己确认这一点。

## 2. 第一个节点：pg1

在 pg1 上初始化数据目录。PostgreSQL 18 的 initdb 默认开启 data checksums，pg_rewind 需要它（或者 `wal_log_hints = on`）。两者都没开时，`synod.bootstrap()` 和 `synod.join()` 会拒绝执行。PostgreSQL 15–17 要加 `PGSETUP_INITDB_OPTIONS="--data-checksums"`，或者在下面的配置里加上 `wal_log_hints = on`。

```bash
/usr/pgsql-18/bin/postgresql-18-setup initdb
```

在 `/var/lib/pgsql/18/data/postgresql.conf` 末尾加上：

```ini
listen_addresses = '*'
shared_preload_libraries = 'pg_synod'

synod.node_id = 1
synod.node_name = 'pg1'
synod.group_name = 'demo'
synod.local_address = '10.0.0.1:7432'
synod.http_address = '10.0.0.1:8008'
synod.replication_conninfo = 'host=10.0.0.1 port=5432 user=replicator dbname=postgres'
synod.seeds = '10.0.0.1:7432,10.0.0.2:7432,10.0.0.3:7432'
synod.auth_secret_file = '/etc/synod/cluster.secret'

# 必须放在最后：复制相关的设置由 pg_synod 写在这个文件里
include_if_exists = 'pg_synod/managed.conf'
```

| 设置 | 说明 |
|---|---|
| `synod.node_id`、`synod.node_name` | 本节点的 ID 和名字，见第 0 节 |
| `synod.group_name` | 集群名，所有成员相同 |
| `synod.local_address` | 本节点组通信端口的监听地址，其他成员也用它连过来 |
| `synod.http_address` | HTTP 健康检查端点，可选 |
| `synod.replication_conninfo` | 其他成员从**本节点**复制时用的连接串。`dbname` 给 pg_rewind 用：它需要连一个普通数据库，复制连接会忽略这一项 |
| `synod.seeds` | 加入集群时去哪里找它，列出数据节点的组通信地址即可（拓扑 B 写 `'10.0.0.1:7432,10.0.0.2:7432'`） |
| `include_if_exists` | `primary_conninfo`、`primary_slot_name`、`synchronous_standby_names` 由 pg_synod 写进 `pg_synod/managed.conf`。不要在其他地方设置这三项，后读到的会覆盖它 |

在 `/var/lib/pgsql/18/data/pg_hba.conf` 里允许成员之间复制，以及 pg_rewind 的普通连接：

```
host  replication  replicator  10.0.0.0/24  scram-sha-256
host  postgres     replicator  10.0.0.0/24  scram-sha-256
```

启动：

```bash
systemctl enable --now postgresql-18
```

创建扩展和复制用户，然后引导集群：

```bash
sudo -iu postgres psql <<'EOF'
CREATE EXTENSION pg_synod;
CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'change-me';
-- pg_rewind 以非超级用户运行时需要这几个函数
GRANT EXECUTE ON FUNCTION pg_catalog.pg_ls_dir(text, boolean, boolean) TO replicator;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_stat_file(text, boolean) TO replicator;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_read_binary_file(text) TO replicator;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_read_binary_file(text, bigint, bigint, boolean) TO replicator;
SELECT raft_state FROM synod.local_status();
EOF
```

`raft_state` 是 `learner` 时，就可以引导了（刚启动的一两秒内后台进程还在启动 Raft 节点，稍等再查）：

```bash
sudo -iu postgres psql -c "SELECT synod.bootstrap()"
```

它返回 `bootstrapped cluster "demo" with this node as primary`。扩展要建在 `postgres` 库里：pg_synod 的后台进程连接 `synod.database`，默认是 `postgres`。

这时 pg1 已经是一个单成员集群的主库：

```bash
synod status -D /var/lib/pgsql/18/data
```

`synod status -D` 从数据目录的配置里读出组通信地址和密钥文件。在别的机器上，用 `--address 10.0.0.1:7432 --auth-secret-file /etc/synod/cluster.secret` 代替 `-D`。

## 3. witness（拓扑 B）

只有两个数据节点时，没有 witness 就只有两票：任何一个成员宕机，剩下的一票都不过半，集群无法选主。witness 补上第三票。

在 witness 主机上写一个 unit：

```bash
cat > /etc/systemd/system/synod-witness.service <<'EOF'
[Unit]
Description=pg_synod witness
Wants=network-online.target
After=network-online.target

[Service]
User=synod
StateDirectory=synod-witness
ExecStart=/usr/local/bin/synod witness --node-id 9 --node-name witness \
    --listen 10.0.0.9:7432 --http 10.0.0.9:8008 \
    --data-dir /var/lib/synod-witness --seed 10.0.0.1:7432 \
    --auth-secret-file /etc/synod/cluster.secret
ExecReload=/bin/kill -HUP $MAINPID
Restart=always
RestartSec=5s

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --now synod-witness
```

pg1 引导之后再启动它。日志里应当有 `joined the cluster through 10.0.0.1:7432`，`synod status` 的成员列表里多出一行 `witness`。第一次启动时，它通过 `--seed` 加入集群；以后的启动从 `/var/lib/synod-witness` 里的 Raft 状态认出自己已是成员。改了 `synod.lease_time` 或 `synod.failover_timeout` 的集群，要给 witness 加上相同的 `--lease-time`、`--failover-timeout`。

## 4. 其他数据节点：clone 再 join

新成员的数据目录用 `synod clone` 从主库复制。它会向 `--target` 指向的任一成员询问当前主库，从主库做 pg_basebackup，然后把本节点自己的设置写进 `postgresql.auto.conf`。`postgresql.conf` 和 `pg_hba.conf` 随数据目录从主库复制过来，不需要再改。

在 pg2 上（数据目录必须为空或不存在，不要运行 initdb）：

```bash
sudo -iu postgres /usr/local/bin/synod clone -D /var/lib/pgsql/18/data \
    --target 10.0.0.1:7432 --auth-secret-file /etc/synod/cluster.secret \
    --node-id 2 --node-name pg2 --local-address 10.0.0.2:7432 \
    --replication-conninfo 'host=10.0.0.2 port=5432 user=replicator dbname=postgres' \
    --set synod.http_address=10.0.0.2:8008 \
    --pg-basebackup /usr/pgsql-18/bin/pg_basebackup
systemctl enable --now postgresql-18
sudo -iu postgres psql -c "SELECT synod.join()"
```

`synod.join()` 通过 `synod.seeds` 找到集群，把本节点加为投票成员，返回 `joined the cluster through 10.0.0.1:7432`。拓扑 A 在 pg3 上照做，把其中的 `2` 换成 `3`。

clone 时 pg_basebackup 会先在主库上建好新成员的复制槽 `synod_pg_<ID>`，从备份开始就为它保留 WAL，所以 clone 和 join 之间隔多久都不要紧。

## 5. 验证

### 5.1 集群状态

在任一数据节点上：

```bash
synod status -D /var/lib/pgsql/18/data
```

健康的集群看起来像这样（拓扑 A）：主库是 pg1，pg2、pg3 在流复制，落后 0 字节，同步配置已确认，退出码 0。

```
cluster     demo   raft leader pg1
primary     pg1   term 1   timeline 1
sync        ANY 1 ("pg2", "pg3")   [strict]
transition  none
level       1

ID  NAME  ROLE   ZONE  ADMIN   STATE      POSITION       LAG  SEEN
1   pg1   voter  -     online  primary    0/4000000@tl1  -    0.3s ago
2   pg2   voter  -     online  streaming  0/4000000@tl1  0 B  0.3s ago
3   pg3   voter  -     online  streaming  0/4000000@tl1  0 B  0.2s ago

health      ok
```

拓扑 B 的成员列表里是 pg1、pg2 和一行 `9 witness witness ... witness`，同步配置是 `ANY 1 ("pg2")`。

退出码：0 健康，1 降级（最后列出问题），2 用法错误，3 连不上，可以直接接入监控。加 `--json` 输出机器可读的格式。

### 5.2 同步复制

pg_synod 自动维护 `synchronous_standby_names`：拓扑 A 有两个备库，是 `ANY 1 ("pg2", "pg3")`；拓扑 B 只有一个，是 `ANY 1 ("pg2")`。提交至少要等一个备库确认，所以任何单点故障都不丢已提交的数据。

这也意味着拓扑 B 里只剩一个数据节点时（备库宕机，或主库宕机、备库接任之后），提交会一直等另一个回来，见 6.1 节。宁可在这种时候降级为异步复制、换取可写，可以用 `synod set-sync-mode relaxed`：只剩一个数据节点约 10 秒后，提交不再等待，`synod status` 显示 `[relaxed, degraded]`。代价是这段时间里的提交只在一台机器上，它再宕机就会丢失。见 design.md 第 8 节的“宽松同步模式”。

```bash
# pg1 上
sudo -iu postgres psql -c "SHOW synchronous_standby_names"
sudo -iu postgres psql -c "CREATE TABLE t (id int); INSERT INTO t VALUES (1)"
# pg2 上
sudo -iu postgres psql -c "SELECT * FROM t"
```

### 5.3 应用怎么连

应用不需要知道谁是主库。`synod conninfo` 生成一个多主机连接串，libpq 会依次尝试，只连上可写的那个：

```bash
synod conninfo -D /var/lib/pgsql/18/data --dbname app --user alice
# host=10.0.0.1,10.0.0.2,10.0.0.3 port=5432,5432,5432 dbname=app user=alice target_session_attrs=read-write connect_timeout=3
```

用 HAProxy 或 VIP 的做法见 design.md 第 8 节的“HTTP 健康端点”和“回调与 VIP”。HTTP 端点与 Patroni 同名，例如：

```bash
curl -s -o /dev/null -w '%{http_code}\n' http://10.0.0.1:8008/primary   # 主库返回 200
curl -s -o /dev/null -w '%{http_code}\n' http://10.0.0.2:8008/primary   # 备库返回 503
```

## 6. 故障转移演练

### 6.1 主库宕机

在 pg1 上停掉 PostgreSQL，模拟主库所在主机宕机（`systemctl stop` 停下的服务不会被 systemd 拉起）：

```bash
systemctl stop postgresql-18
```

在 pg2 上观察：

```bash
watch -n1 synod status -D /var/lib/pgsql/18/data
```

大约 10 秒后（实测 10 s），pg2 或 pg3 中 WAL 最新的一个被提升为新主库，另一个转而跟随它。这 10 秒里：约 5 秒判定主库失联（`synod.failover_timeout`），然后冻结、收集各备库的 WAL 位置、选主、提升。由于提交至少等一个备库确认，新主库一定包含所有已提交的数据。

此时 pg1 离线，`synod status` 报告 `pg1 is unreachable`，退出码 1。用 5.3 节的连接串写入，会落到新主库上。

拓扑 B 里是 pg2 当选（同样约 10 秒），靠 pg2 和 witness 的两票过半。但同步配置变成了 `ANY 1 ("pg1")`，而 pg1 不在，所以 pg2 上的提交会一直等到 pg1 回来才返回（strict 模式下的预期行为，见 5.2 节）。

### 6.2 旧主库回来

```bash
systemctl start postgresql-18
```

pg_synod 的安全启动让每个已入组的节点都以备库启动，所以 pg1 不会以主库身份接受写入。像这里这样正常停机的旧主库，WAL 没有分叉，直接跟随新主库，几秒后 `synod status` 恢复健康（实测 3 s）。拓扑 B 里等着的提交这时返回。

如果旧主库有新主库没有的 WAL（例如断网后还写了几笔 `synchronous_commit = local` 的事务），它会发现分叉、请求 rewind 并关机；systemd 拉起它时，`synod preflight` 以 `replicator` 执行 pg_rewind，日志里有 `synod preflight: rewound from host=10.0.0.2 ...`，之后它作为备库跟随新主库。实测从网络恢复到集群健康约 15 s，全程不需要人工介入。那几笔没有备库确认过的事务会被丢弃。

### 6.3 计划内切换

把主库切回 pg1：

```bash
synod switch-over -D /var/lib/pgsql/18/data --target pg1
```

命令等到 pg1 就任主库后返回，输出 `pg1 is the primary (term 3)`（实测约 8 s）。计划内切换不丢数据。

### 6.4 硬杀

也可以试更粗暴的方式，例如在主库上 `kill -9` postmaster，或者直接断电：

```bash
kill -9 "$(head -1 /var/lib/pgsql/18/data/postmaster.pid)"
```

systemd 在 5 秒后拉起它（`RestartSec`），它以备库启动；集群照常选出新主库，旧主库重新入组。实测 11 s 后集群恢复健康。

## 7. 接下来

| 要做的事 | 怎么做 |
|---|---|
| 修改所有成员的 PostgreSQL 参数 | `synod set work_mem 64MB`。各成员先用 PostgreSQL 校验再写入 managed.conf；需要重启的参数用 `synod restart` 滚动重启 |
| 维护某台主机 | `synod pause` 暂停自动故障转移，维护完 `synod resume` |
| 监控 | 抓取各成员的 `http://<成员>:8008/metrics`；`synod status` 的退出码可以直接做存活检查 |
| WAL 归档与时间点恢复 | design.md 第 8 节的“WAL 归档”和“从备份恢复出新集群” |
| 跨机房 | `synod set-zone`、`synod set-zone-priority`；跨地域容灾用备用集群 |
| 移除成员 | `synod remove-member pg3`。节点 ID 3 以后不能再用 |

所有管理命令见 `synod --help`。每条命令都可以用 `-D <数据目录>` 或 `--address <成员组通信地址>` 指定连哪个成员。

## 常见问题

**`synod.bootstrap()` 或 `synod.join()` 报 `pg_rewind needs data checksums or wal_log_hints`。** 数据目录没有开 data checksums，也没有设 `wal_log_hints = on`。这样故障转移后分叉的成员无法回卷，只能整个重新复制。在 `postgresql.conf` 里加上 `wal_log_hints = on` 并重启，再执行一次。

**`synod.bootstrap()` 或 `synod.join()` 报 `cannot reach 10.0.0.x:7432`。** 本节点的组通信还没起来。刚启动时，后台进程需要一两秒启动 Raft 节点，等 `SELECT raft_state FROM synod.local_status()` 有值后再试。一直不行就看 PostgreSQL 日志：最常见的是 `synod.local_address` 不在回环地址上，又没有配置 `synod.auth_secret_file` 或 mTLS，组通信拒绝启动。按 1.3 节配置密钥后重启。

**`synod status` 退出码 3。** 连不上组通信端口：检查地址、防火墙（7432 要在成员之间互通），以及是否带了密钥文件。

**`sudo -iu postgres synod ...` 报 `synod: command not found`。** sudo 的 `secure_path` 不含 `/usr/local/bin`，写全路径 `/usr/local/bin/synod`。

**新成员一直不流复制。** 看它的 PostgreSQL 日志：常见原因是 `pg_hba.conf` 没放行 `replicator`，或者 `.pgpass` 的密码、权限不对（必须是 0600，属于 `postgres`）。

**想重来一遍。** 停掉全部服务，清空每台数据节点的 `/var/lib/pgsql/18/data` 和 witness 的 `/var/lib/synod-witness`，从第 2 节开始。节点 ID 只在同一个集群里不能复用，新集群可以重新从 1 开始。
