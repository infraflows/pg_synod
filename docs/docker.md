# 在 Docker 中运行

`ghcr.io/infraflows/pg_synod` 以官方 `postgres` 镜像为基础，加入了 pg_synod 扩展、`synod` 命令行工具和一个入口脚本。官方镜像原有的环境变量（`POSTGRES_PASSWORD`、`POSTGRES_INITDB_ARGS` 等）和 `/docker-entrypoint-initdb.d/` 用法都不变。概念和各项设置的含义见[入门文档](getting-started.md)，本文只说明容器里的不同之处。

## 镜像标签

| 标签 | 内容 |
| --- | --- |
| `0.1.0-pg15` … `0.1.0-pg18` | pg_synod 0.1.0，对应 PostgreSQL 大版本 |
| `pg15` … `pg18` | 该大版本上最新的 pg_synod |
| `0.1.0`、`latest` | PostgreSQL 18 |

镜像支持 amd64 和 arm64。PostgreSQL 小版本跟随构建时的官方镜像。

## 入口脚本做了什么

入口脚本是官方入口脚本的扩展，多做三件事：

1. **第一个成员。** 数据目录为空且没有设置 `SYNOD_CLONE_FROM` 时，按官方流程执行 initdb，并额外完成以下配置：
   - 在 `postgresql.conf` 里写入 `shared_preload_libraries`、`wal_log_hints = on`（PostgreSQL 18 之前的 initdb 默认不开数据校验和，pg_rewind 需要二者之一）、各项 `SYNOD_*` 设置和 `include_if_exists = 'pg_synod/managed.conf'`；
   - 在 `pg_hba.conf` 里加入复制用户的 `replication` 行；
   - 创建扩展和复制用户，并授予 pg_rewind 所需的函数权限。
2. **新成员。** 数据目录为空且设置了 `SYNOD_CLONE_FROM` 时，不执行 initdb，而是用 `synod clone --target` 从集群的主库复制数据目录，再把本成员的身份和其他 `SYNOD_*` 设置写进 `postgresql.auto.conf`。clone 失败时清空数据目录，容器以非零状态退出。由重启策略稍后重试，因此先启动新成员、后引导集群也可以。
3. **每次启动前**运行 `synod preflight`，相当于 systemd 部署里的 `ExecStartPre`。pg_synod 需要回卷（rewind）或重新复制数据目录时，会先让数据库停下；容器随之退出，由重启策略拉起，下一次启动时由 preflight 完成回卷或复制。

引导（`synod.bootstrap()`）和加入（`synod.join()`）仍由管理员手动执行，以免两个容器各自引导出两个集群。

**重启策略必须对正常退出也生效**，即 `unless-stopped` 或 `always`。pg_synod 主动停下数据库时是正常退出，`on-failure` 不会拉起。

## 环境变量

以下变量只在创建数据目录时读取。之后要改设置，用 `synod set`、`synod.set_setting()` 或 `ALTER SYSTEM`。

| 变量 | 说明 |
| --- | --- |
| `SYNOD_NODE_ID`、`SYNOD_NODE_NAME`、`SYNOD_LOCAL_ADDRESS`、`SYNOD_REPLICATION_CONNINFO` | 必填，对应本成员的同名 `synod.*` 设置。`SYNOD_LOCAL_ADDRESS` 必须是 IP 地址加端口，不能写主机名 |
| `SYNOD_<名称>` | 其他任意 pg_synod 设置 `synod.<名称>`，例如 `SYNOD_SEEDS`、`SYNOD_HTTP_ADDRESS`、`SYNOD_AUTH_SECRET_FILE`、`SYNOD_ZONE`、`SYNOD_GROUP_NAME` |
| `SYNOD_CLONE_FROM` | 已有成员的组通信地址（`host:port`）。设置后，本成员从集群复制数据目录 |
| `SYNOD_REPLICATION_USER` | 成员之间复制和回卷所用的角色，默认 `replicator`，须与 `SYNOD_REPLICATION_CONNINFO` 里的 `user` 一致 |

以下变量每次启动都读取：

| 变量 | 说明 |
| --- | --- |
| `SYNOD_REPLICATION_PASSWORD`、`SYNOD_REPLICATION_PASSWORD_FILE` | 复制角色的密码。第一个成员用它创建角色，每个成员每次启动时把它写进 `PGPASSFILE`，供 walreceiver、pg_rewind 和 pg_basebackup 使用 |

新成员复制来的 `postgresql.conf` 里已有集群共用的设置，例如 `synod.group_name`、`synod.seeds` 和 `synod.auth_secret_file`。各成员自己的设置要在本成员上另外设置，例如 `SYNOD_HTTP_ADDRESS`。

**集群密钥文件**要能被容器里的 `postgres` 用户（uid 999）读取，并且权限不宽于 0640，否则 pg_synod 拒绝启动。例如：

```bash
openssl rand -hex 32 > cluster.secret
sudo chown 999:999 cluster.secret
sudo chmod 600 cluster.secret
```

## 用 compose 起一个三节点集群

仓库里的 [`packaging/docker/compose.yaml`](../packaging/docker/compose.yaml) 在一台 Docker 主机上起三个成员，网络为 `172.28.0.0/24`，成员使用固定地址。先在该文件所在的目录准备好密钥文件，然后：

```bash
export POSTGRES_PASSWORD=change-me REPLICATION_PASSWORD=change-me-too
docker compose up -d pg1
docker compose exec pg1 psql -U postgres -c 'SELECT synod.bootstrap()'
docker compose up -d pg2 pg3
docker compose exec pg2 psql -U postgres -c 'SELECT synod.join()'
docker compose exec pg3 psql -U postgres -c 'SELECT synod.join()'
docker compose exec -u postgres pg1 synod status
```

`synod` 在容器内默认使用 `$PGDATA`，所以 `status`、`conninfo`、`switch-over` 等命令不需要带 `-D`。

PostgreSQL 17 及更早版本的官方镜像把数据目录放在 `/var/lib/postgresql/data`，用这些版本时把卷挂到这个路径。PostgreSQL 18 的数据目录在 `/var/lib/postgresql/18/docker`，卷挂在 `/var/lib/postgresql`。

## witness

同一个镜像可以运行 witness，命令以 `synod` 开头时，入口脚本以 `postgres` 用户直接运行它。数据目录用镜像里准备好的 `/var/lib/synod-witness`：

```bash
docker run -d --name witness --restart unless-stopped --network synod_synod --ip 172.28.0.19 \
  -v witness:/var/lib/synod-witness -v ./cluster.secret:/etc/synod/cluster.secret:ro \
  ghcr.io/infraflows/pg_synod:pg18 \
  synod witness --node-id 9 --node-name witness --listen 172.28.0.19:7432 \
    --data-dir /var/lib/synod-witness --seed 172.28.0.11:7432 \
    --auth-secret-file /etc/synod/cluster.secret
```

## 测试

`tests/docker/run.sh` 用上面的 compose 文件验证镜像。它依次检查：

- 引导、clone、join，以及 witness 加入；
- 主库停止后的故障转移；
- 网络分区造成分叉后，由重启策略和 preflight 完成回卷；
- 主库进程被杀后自动恢复；
- 计划内切换。

发布流程会对每个 PostgreSQL 大版本的镜像各跑一遍这个测试。在本地运行（需要 root）：

```bash
make package image docker-test PG=pg18
```
