# pg_synod @VERSION@，PostgreSQL @PG_MAJOR@，Linux @ARCH@

pg_synod 是基于 Raft 的 PostgreSQL 单主高可用扩展。本包包含：

| 路径 | 内容 |
| --- | --- |
| `lib/pg_synod.so` | 扩展的库文件 |
| `extension/` | `pg_synod.control` 和各版本的 SQL 脚本（含升级脚本） |
| `bin/synod` | 命令行工具：preflight、clone、status、witness 等 |
| `install.sh` | 安装脚本 |

二进制需要 glibc 2.28 或更新的版本，例如 RHEL / Rocky / AlmaLinux 8 及以上、Debian 11 及以上、Ubuntu 20.04 及以上。扩展只能装进 PostgreSQL @PG_MAJOR@，其他大版本请下载对应的包。

## 安装

在每台数据节点上以 root 运行：

```bash
./install.sh
```

脚本按以下顺序查找 PostgreSQL @PG_MAJOR@ 的 `pg_config`：环境变量 `$PG_CONFIG`，PGDG 的 `/usr/pgsql-@PG_MAJOR@/bin/pg_config`（RHEL 系）或 `/usr/lib/postgresql/@PG_MAJOR@/bin/pg_config`（Debian 系），最后是 `PATH` 中的 `pg_config`。找到后把扩展装进它给出的目录，再把 `synod` 装到 `/usr/local/bin`。可用的选项：

- `--pg-config <path>`：指定 `pg_config`；
- `--pkglibdir <dir>` 和 `--extension-dir <dir>`：直接指定安装目录；
- `--bindir <dir>`：指定 `synod` 的安装目录；
- `--no-synod`：只装扩展。witness 主机不需要 PostgreSQL，只要拷贝 `bin/synod` 即可。

装好之后的配置、引导和加成员，见入门文档：<https://github.com/infraflows/pg_synod/blob/main/docs/getting-started.md>

## 许可证

MIT 或 Apache-2.0，二选一。见 `LICENSE-MIT` 和 `LICENSE-APACHE`。
