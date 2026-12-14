# managed.conf 样例

pg_synod 的控制器把复制相关的设置写进每个成员数据目录下的 `pg_synod/managed.conf`，然后 reload。`postgresql.conf` 需要包含：

```
include_if_exists = 'pg_synod/managed.conf'
```

这个文件由 pg_synod 生成，不要手工编辑；其中的设置也不要在 `postgresql.conf` 或 `postgresql.auto.conf` 里再写一遍，否则后者会覆盖它。

这里的两个文件就是控制器为一个三成员集群（pg1 主库，pg2、pg3 备库）写出的内容：开启了逻辑槽故障转移（`synod.failover_slots = on`），并用 `synod.set_setting('work_mem', '64MB')` 设了一条集群级设置，所以所有可能出现的行都在里面。`work_mem` 是 PostgreSQL 自己的参数（每个排序或哈希操作可用的内存），这里只是拿它演示集群级设置：`synod.set_setting()` 可以下发任何 PostgreSQL 参数，各成员先用 PostgreSQL 校验，它不认识或不接受的值不会写进 managed.conf。

| 文件 | 内容 |
|---|---|
| `managed.primary.conf` | 主库 pg1 |
| `managed.standby.conf` | 备库 pg2，跟随 pg1 |

各行的含义：

| 设置 | 主库 | 备库 | 说明 |
|---|---|---|---|
| 集群级设置 | ✓ | ✓ | `synod.set_setting()` 设置的值，各成员先用 PG 自己校验，本机不接受的值不写入 |
| `primary_conninfo` | 空 | 主库的 `synod.replication_conninfo`，加上本成员名作为 `application_name` | 开启逻辑槽故障转移时还会补上 `dbname`（取 `synod.database`） |
| `primary_slot_name` | 空 | `synod_pg_<节点 ID>` | 复制槽按节点 ID 命名，主库为每个数据成员维护一个 |
| `synchronous_standby_names` | `ANY k (...)` | 空 | 当前同步配置；宽松模式降级时为空 |
| `synchronized_standby_slots` | ✓ | | 仅在开启逻辑槽故障转移时：逻辑 walsender 要等待的物理槽 |
| `sync_replication_slots`、`hot_standby_feedback` | | ✓ | 仅在开启逻辑槽故障转移、且本成员可被选为主库时 |

两个文件由测试 `crates/cluster/tests/managed_conf.rs` 校验：控制器的输出一变，测试就失败。确实要改时，用下面的命令重新生成后一并提交：

```bash
SYNOD_WRITE_CONF=1 cargo test -p cluster --test managed_conf
```
