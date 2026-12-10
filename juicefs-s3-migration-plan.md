# JuiceFS → S3 数据迁移与持续同步方案

> 基于 `juicefs sync`（sync-only fork）的 TB 级文件迁移 + 日常增量同步落地方案。
> 整理日期：2026-11-25；2026-11-26 完成本机模拟测试（MySQL 9.6 + MinIO ×2）后修订定稿。所有结论均已对照源码并实测验证。

---

## 1. 需求与结论

**需求**：应用通过指定文件目录，将文件系统内的文件传到指定 S3；文件名不变但内容可能变化；需要可追溯每次同步了哪些文件。

**核心结论**：

| 问题 | 结论 |
|---|---|
| 能否实现 | ✅ `juicefs sync` 就是为"任意目录 → S3"设计的 |
| 内容变了会漏传吗 | 默认按**大小**判断会漏（同大小内容变化）；用 `--update`（mtime 判断）即可覆盖 |
| TB 级怎么做 | 首次全量 + 周期增量；日常增量用 `--update`，不要常态化 `--check-all` |
| 源文件删除会删 S3 吗 | **不会**。默认零删除，S3 端永久保留（符合"可恢复"诉求） |
| 怎么审计 | `--db` 落 MySQL，每次运行一条任务记录 + 每文件明细 |
| MySQL 建几个库 | **两个**：`sync_jobs` + `juicefs_sync`，DSN 指向 `sync_jobs`（gate 表自动建在其中，2026-11-26 实测） |

---

## 2. 关键机制（决策依据）

### 2.1 默认增量判断的坑：只看大小

`pkg/sync/sync.go:1848-1862` 的判断逻辑：

- **默认**：源与目标大小不同 → 覆盖；**大小相同 → 直接跳过**。同名同大小但内容变化 → **会漏传**。
- `--update` / `-u`：源 mtime 晚于目标 → 覆盖（依赖 mtime 可信）。
- `--check-all`：大小相同的也**逐字节比对**（两端分片并行读），不一致才重传。最稳但代价高。
- `--force`：全量覆盖。

| 方式 | 判断依据 | 抓"同大小内容变化" | 开销 |
|---|---|---|---|
| 默认 | 大小 | ❌ | 最小 |
| `--update` | mtime | ✅（mtime 随内容更新时） | 极小（仅 Head/列举） |
| `--check-all` | 大小 + 逐字节比对 | ✅ | 高（未变文件也要两端各读一遍） |
| `--force` | 无（全传） | ✅ | 最大 |

**本方案选择 `--update`**：已确认应用写文件时 mtime 会更新。

### 2.2 mtime 的语义（S3 侧）

- mtime = Linux 文件系统的 st_mtime（内容修改时间），区别于 ctime（元数据变化）和 atime（访问时间）。
- 本 fork 的 S3 后端**未实现 `Chtimes`**：上传到 S3 后对象的 mtime 是**上传时刻**，不是源文件时间。
- `--update` 逻辑依然自洽：内容变 → 源 mtime 晚于上次上传时间 → 覆盖；未变 → 早于 → 跳过。
- 唯一盲区：刻意保留旧 mtime 的写入方式（`cp -p`、解 tar 带 `-p` 等）会被 `--update` 跳过——必要时用 `--check-all` 兜底。

### 2.3 `--check-new`：传后校验

- 含义：**本次新上传**的文件，传完后从 S3 回读，与源算 CRC32 比对，不一致记 failed。
- 源端校验和在上传流中顺带计算（零额外 I/O）；目标端并行分片回读，速度 ≈ 同等数据量的 S3 下载。
- 与文件筛选无关——传哪些仍由 `--update` 等决定。
- 首次迁移时所有文件都是新上传，是唯一需要端到端完整性担保的时刻，**必开**；日常增量只校验变化的少量文件，建议常开。
- 三兄弟区分：`--check-new` 校验本次新传的；`--check-all` 校验全部（含未变）；`--check-change` 传完确认源在传输中未被改。

### 2.4 `--db`：审计 + 双层门卫

`--db mysql://user:pass@host:3306/sync_jobs`（DSN 库名指向已存在的库即可，推荐 `sync_jobs`）自动建表（库须已存在，或账号有建库权限）：

- **`sync_jobs` 表**：每次运行一行——job id、源/目标 URL、起止时间、total/copied/skipped/failed/deleted 计数、总字节数、状态。
- **每 job 一张明细表**（表名 = `objects_<jobid>`，在 `juicefs_sync` 库）：每个对象的 key、size、status（copied/skipped/failed/deleted）、error_msg、起止时间；`source_mtime`/`target_mtime` 两列仅 `--scan` 模式填充（见附录运维细节 4-5）。
- `--db-record-status` 控制记录哪些状态，**默认只记 `copied,failed`**；本方案显式指定 `copied,skipped,failed`（不需要 deleted，见 2.5）。
- **附带能力——双层门卫**（设 `--db` 自动启用，`pkg/sync/gate.go`）：
  - 第一层：DB 记录该 key 上次成功时的源 mtime，未变 → 直接跳过，**零 S3 API 调用**；
  - 第二层：mtime 变了的才 Head 目标端裁决（目标 mtime ≥ 源 → 跳过保护目标）。
  - 对 TB 级周期同步是实质的性能优化；门卫记录天然跨运行/多 worker 共享——gate 表名由 src/dst 自动决定（`sync_records_v2_<md5(src|dst)[:8]>`），不需要额外参数（`--gate-table` 已删除）。

### 2.5 删除语义（重要）

- 所有删除逻辑被 `DeleteSrc / DeleteDst / DeleteSrcAfter` 三个开关 gated（`pkg/sync/sync.go:1625, 1817, 1878`），仅由 `--delete-src`、`--delete-dst`、`--delete-src-after` 显式打开。
- **不带这些参数 = 零删除**。源文件删除后，下次同步只是"列举不到"，S3 副本原样保留——正是"可恢复"诉求。
- 同名文件在源上重建后，mtime 是新的，会重新上传覆盖 S3 旧版本（符合恢复语义）。
- `deleted` 只是 DB 记录的过滤词，不用删除参数就永远不会出现；本方案不使用任何 `--delete-*`。
- 衍生影响：S3 只增不减，存储量持续累积（备份语义，非镜像语义）。

---

## 3. 架构

```
应用写文件 (/data/mydir, mtime 随内容更新)
        │
        ▼
┌─ juicefs sync ────────────────────────────────────────┐
│ 首次全量 → 周期增量（cron + flock）                     │
│ --update 增量判断 + 双层门卫（DB 记录 mtime）            │
│ --check-new 传后 CRC32 校验                             │
│ --db 结果落 MySQL（审计 + 失败清单）                     │
└───────────────────────────────────────────────────────┘
        │
        ▼
   s3://mybucket/prefix/（含断点 checkpoint，只增不减）
        │
        ▼
   查询体系：MySQL（审计）/ Prometheus（趋势）/ 按次切分日志（排障）
```

---

## 4. 实施步骤

### 4.1 准备

```bash
# 1. 编译
cd <本仓库> && make          # 产出 ./juicefs

# 2. MySQL：最终决策 = 只建两个库，--db 的 DSN 指向 sync_jobs（gate 表自动建在其中，实测验证）：
#    CREATE DATABASE IF NOT EXISTS sync_jobs;      -- 任务汇总（硬编码）+ gate 表（自动建）
#    CREATE DATABASE IF NOT EXISTS juicefs_sync;   -- 每运行的明细表 objects_<jobid>（硬编码）
#    账号无 CREATE DATABASE 权限时须 DBA 预建这两个库；
#    若用 --scan / --scan-single 验收，程序另自动建 scan_jobs/scan_sync（或 single_scan_*）。

# 3. S3 凭证（推荐环境变量，勿写命令行）
export AWS_ACCESS_KEY_ID=xxx
export AWS_SECRET_ACCESS_KEY=xxx

# 4. 运行机建议与 S3 同 region，走内网
```

S3 账号所需权限：`s3:ListBucket`、`s3:PutObject`、`s3:GetObject`（校验回读用）。

### 4.2 首次全量迁移（执行一次）

> ⚠️ **实测发现的三个格式硬要求**（2026-11-26 模拟测试验证）：
> 1. **flags 必须全部放在 SRC/DST 两个位置参数之前**（本 fork 用标准库 flag 解析，参数后的 flag 会被当成位置参数而报 "accept at most 2 arguments"）；
> 2. **SRC 与 DST 结尾的 `/` 必须一致**（都带或都不带，否则报 "should both end with path separator"）；
> 3. 非 AWS 的自建 S3 端点（MinIO/Ceph 等）会被默认探测成 https，需显式加 `--no-https`。

```bash
nohup ./juicefs sync \
  -p 50 --check-new --enable-checkpoint \
  --db mysql://syncuser:syncpass@dbhost:3306/sync_jobs \
  --db-record-status copied,skipped,failed \
  --no-https \
  /data/mydir/ s3://mybucket/prefix/ \
  > sync-full-$(date +%Y%m%d).log 2>&1 &

tail -f sync-full-*.log                 # 看进度
curl -s 127.0.0.1:9567/metrics | grep juicefs_sync   # Prometheus 指标
```

- **中断/失败**：原命令重跑，checkpoint 存于**目标 S3 桶**，自动断点续传（换机器也行）。
- **迁移期间应用持续写入**：收尾时**把原命令再跑一次**即可抓迁移中新增/变更的文件
  （开了 `--db` 时第一层 gate 命中直接跳过、零 Head，成本很低）；想先看差异就跑 `--scan`。
  ⚠️ `--double-check` 已移除：它会无视 `--exclude`/`--include`、覆盖目标端更新的数据、
  Head 失败当「不存在」直接覆盖，`--dry` 下也真写数据 —— 不要再加。
- 想推倒重来：`--checkpoint-force-reset`。
- 连接串格式：AWS 用 `s3://bucket.s3.region.amazonaws.com/prefix/`；自建端点用 path-style `s3://AK:SK@host:port/bucket/prefix/`。

### 4.3 日常增量同步

脚本 `/opt/juicefs/run-sync.sh`（一次运行一个日志文件，cron 不需要 nohup）：

```bash
#!/usr/bin/env bash
set -u

LOCK=/tmp/juicefs-sync.lock
LOG_DIR=/opt/juicefs/logs
RETENTION_DAYS=30

exec 9>"$LOCK"
flock -n 9 || exit 0   # 上次未跑完则跳过（重叠不会搞坏数据，只是省资源）

mkdir -p "$LOG_DIR"
LOG="$LOG_DIR/sync-incr-$(date +%Y%m%d-%H%M%S).log"

/opt/juicefs/juicefs sync \
  --update -p 20 --check-new \
  --db mysql://syncuser:syncpass@dbhost:3306/sync_jobs \
  --db-record-status copied,skipped,failed \
  --no-https \
  /data/mydir/ s3://mybucket/prefix/ \
  > "$LOG" 2>&1
rc=$?

find "$LOG_DIR" -name 'sync-incr-*.log' -mtime +"$RETENTION_DAYS" -delete
exit $rc
```

crontab（每 10 分钟）：

```cron
*/10 * * * * /opt/juicefs/run-sync.sh
```

要点：每次运行幂等；有 failed 下次运行自动补（门卫记录非 success 会重新进入同步）；日志按次切分，与 DB 一次一行的 `sync_jobs` 对应（日志头有 `Syncing to db with job ID: xxx`）；日志保留 30 天。

---

## 5. 审计与监控

### 5.1 SQL 查询

```sql
-- 每次运行汇总
SELECT id, start_time, end_time, total_objects, copied_objects,
       skipped_objects, failed_objects, total_bytes, status
FROM sync_jobs ORDER BY start_time DESC;

-- 某次传了哪些（表名 = objects_<job id>，在 juicefs_sync 库）
SELECT source_key, size, status, start_time, end_time
FROM juicefs_sync.objects_mybucket_prefix_20261125093012000001 WHERE status = 'copied';

-- 失败清单
SELECT source_key, error_msg FROM juicefs_sync.objects_mybucket_prefix_xxx WHERE status = 'failed';
```

### 5.2 日志排障

```bash
ls -t /opt/juicefs/logs/ | head -1                        # 最近一次日志
grep -iE "fail|don't match" /opt/juicefs/logs/sync-incr-xxx.log
grep "job ID" /opt/juicefs/logs/sync-incr-xxx.log         # 反查 DB job
```

### 5.3 指标

`--metrics`（默认 `127.0.0.1:9567`）暴露 `juicefs_sync_*` 指标：copied/skipped/failed 对象数与字节数，接 Prometheus 看趋势。

---

## 6. 异常处理速查

| 情况 | 做法 |
|---|---|
| 任务中断 | 原命令重跑，checkpoint 续传 |
| 个别文件 failed | 重跑自动修复；查 `--db` 的 error_msg |
| 怀疑 `--update` 漏传（人工拷入带旧 mtime 的文件） | 低峰跑一次 `--check-all` 兜底 |
| 想确认两端一致 | `./juicefs sync --scan SRC DST --db ...`（只对比不传输，落库） |
| 想推倒重来 | `--checkpoint-force-reset` |
| S3 端清理历史文件 | 手动删，同步任务不会误传回去（除非反向同步） |

---

## 7. 注意事项与边界

1. **mtime 是本方案的信任基石**：应用写文件必须更新 mtime（已确认）。若未来出现保留旧 mtime 的写入路径，用 `--check-all` 定期兜底。
2. **S3 存储只增不减**：备份语义，留意存储用量增长。
3. **`--db` 与双层门卫绑定**：不用 `--db` 就没有门卫（仍有 `--update` 逻辑，只是未变文件会多发 Head 请求）。
4. **MySQL 可用性**：DB 挂了同步不会失败（门卫初始化失败会 warn 后降级为无门卫模式），但审计记录会缺失——建议给 DB 也做监控。
5. **cron 不要用 nohup**：无终端环境天然免疫 SIGHUP；按次切分日志靠脚本实现。
6. **凭证不落命令行**：用环境变量或 `~/.aws/credentials`。

### 9. TDSQL 兼容性（Q&A 补充）

**问：支持 TDSQL 吗？** 支持。DB 层驱动为标准 `go-sql-driver/mysql` v1.9.3，走 MySQL 协议；用到的语法（`ENGINE=InnoDB`、`utf8mb4`、`AUTO_INCREMENT`、`DATETIME`、`UNIQUE KEY`、批量 `IN` 查询、`ON DUPLICATE KEY UPDATE`）TDSQL 全部兼容。

三个实操注意点：

1. **只建两个库，DSN 指向 `sync_jobs`（最终决策，实测验证）**：审计部分写死用 `sync_jobs`（任务汇总）+ `juicefs_sync`（每 job 明细表）两个库（`pkg/sync/db/mysql.go:16-17`）；**gate 表落在 DSN 路径里指定的库**（`pkg/sync/db/gate_service.go:215`），程序不自动建库——DSN 指向不存在的库时 gate 建表失败、静默降级为无门卫模式。因此 DSN 必须指向一个已存在的库，**直接指向 `sync_jobs` 即可**（gate 表自动建在其中），无需第三个库：
   ```sql
   CREATE DATABASE IF NOT EXISTS sync_jobs;      -- 任务汇总 + gate 表
   CREATE DATABASE IF NOT EXISTS juicefs_sync;   -- 每运行一次的文件明细表
   ```
   对应 `--db mysql://user:pass@host:3306/sync_jobs`。若使用 `--scan`/`--scan-single`，程序还会自动建 `scan_jobs`/`scan_sync`（或 `single_scan_*`）——有建库权限则无需理会，否则按同样方式预建。
2. **分布式 TDSQL 的 shardkey 约束**：程序自动建表的默认 DDL 未考虑 shardkey（唯一键必须包含 shardkey）。若使用分布式版（非 TDSQL-C/单机版），建议把建表语句给 DBA 手工建好——程序用 `CREATE TABLE IF NOT EXISTS`，表已存在会跳过。gate 表 `sync_records_v2` 的参考 DDL 在 `pkg/sync/db/gate_record.go:19` 注释中，可按 `key_hash` 做 shardkey。TDSQL-C / 单机版无此问题。
3. **表数量增长**：每运行一次建一张明细表（表名 = job id）。增量频率建议 30 分钟～1 小时起，并定期归档清理旧明细表。

**验证**：小规模试跑一次，日志出现 `Two-layer gate enabled with table: sync_records_v2` 且库中有记录，即全链路通。

### 10. 可以不用 `--db` / gate 吗？（Q&A 补充）

**问：对象不到 50 万，不想要 gate 表，每次直接迁，有啥影响？**

可以不要。先澄清：gate 跟随 `--db` 自动启用，表名由 src/dst 自动决定（`--gate-table` 已删除，不存在「自定义表名」这回事）；不要 gate 的唯一办法是不带 `--db`（或显式 `--gate off`）。

关键事实（`pkg/sync/sync.go:1657-1673, 1847-1874`）：本 fork 每次同步本来就是**两端全量列举 + 内存归并比对**——目标端 mtime/size 从 S3 列举响应免费获得，逐 key 做 `--update` 判断，**本来就不发逐对象 Head**；且 dst 全量列举无论如何都会执行，gate 也省不掉。50 万对象时每次运行的成本：源目录遍历 + S3 全量列举（≈500 次 ListObjects，数十秒）+ 变化文件的上传与回读校验——**有无 gate 相同**。gate 唯一额外贡献是每次约 1000 次批量 DB 查询 + 变化对象的 upsert。

**结论**：对象 < 50 万且不要求结构化审计时，可去掉 `--db`（连带没有 gate），日志 + Prometheus 指标足够。若保留 `--db`（生产环境建议保留以获审计能力），gate 视为附带即可。比 gate 更影响开销的是同步频率：每次运行都有一次全量列举，变化不频繁时应拉长周期（如 1 小时）。

### 11. 开启 gate 后的实际影响（Q&A 补充）

**问：确认 `--db` 默认开启 gate？开启后有什么影响？**

是，`--db` 在非 scan 模式下自动启用双层门卫（`pkg/sync/sync.go:2707`），gate 初始化失败则 warn 并降级为无门卫模式，同步本身不受影响。

开启后的影响：

1. **增量判断规则被替换**：第二层只比 mtime（目标 mtime ≥ 源 → 跳过保护目标；否则覆盖），不再比大小——相当于强制 mtime 语义，即使忘加 `--update` 也能抓到"同大小内容变化"。`--force` 时门卫整体旁路。
2. **每次运行新增成本**：每 500 key 一批的 gate 查询（50 万对象约 1000 次批量 IN 查询）+ 变化/成功对象的 upsert（异步批量刷盘，不阻塞传输）；S3 请求数与流量不变。
3. **失败自愈更明确**：DB 记录为 failed 或缺失 → 第一层放行重试。
4. **注意**：① 第一层信任 DB 记录的源 mtime，"保留旧 mtime 的写入"会漏（本方案已排除）；② 多机并发跑同一同步天然共享门卫记录（表名由 src/dst 决定，同一对源目必然同一张表）；③ 清理审计明细表时勿删 gate 表。

### 12. 周期同步时 gate 能省掉全量列举吗？（Q&A 补充）

**问：每次指定 `--update --check-new`，是每次全量 ListObjects 后按 mtime 识别，还是走 gate 只看变化的？**

是前者：每次运行都全量列举两端（`pkg/sync/sync.go:1657-1673`，源遍历 + 目标 ListObjects 无条件执行），gate 不参与列举阶段。完整流程：① 全量源遍历 → ② 全量 S3 列举（50 万对象 ≈ 500 次翻页，数十秒）→ ③ 批量查 gate 表，mtime 未变直接跳过 → ④ 变化的才上传 + `--check-new` 回读 → ⑤ gate 记录 upsert。

即：**元数据列举永远是全量的，数据流量永远是增量的**（只有 mtime 变化的文件会上传）。50 万对象下每次运行固定成本约几十秒，S3 列举 API 费用可忽略；同步周期取决于"愿意每次付几十秒列举换多高的实时性"，变化不频繁时 1 小时一次与 10 分钟一次对 S3 效果相同。

### 13. 不建/不指定 gate 库（juicefs_gate）的影响（Q&A 补充）

**问：如果不建 `juicefs_gate`，对我有什么影响？**

逐步追踪（`--db mysql://.../juicefs_gate` 但该库不存在时）：① 审计服务不依赖 DSN 库名，自动建出 `sync_jobs`、`juicefs_sync` 并正常写入——**审计不受影响**；② gate 直连该库 Ping 失败 → 打 warn 日志 `Failed to init gate service: ... falling back to no gate` → gate 静默关闭；③ 同步走"未启用门卫"分支（`sync.go:1847`），用 `--update` 规则从列举元数据判断增量，变化文件照常上传 + `--check-new` 校验。

**结论**：同步正确性、审计、上传校验全部零影响；50 万对象规模下 gate 收益 ≈ 0，唯一失去的是"忘传 `--update` 时按 mtime 判断"的兜底（一直传 `--update` 则无价值）。真正的风险是**静默**——以为 gate 开着实际没开，上线后应以日志确认：`Two-layer gate enabled with table: ...`（gate 开）或 `Failed to init gate service`（gate 关，无妨）。

三个真实选项：A. 建 `juicefs_gate`（三个库，gate 开）；B. DSN 指向已存在的 `sync_jobs`（两个库，gate 开，**推荐**）；C. DSN 指向不存在的库（gate 静默关，其余正常）。

> ✅ **最终决策（2026-11-26 模拟测试后拍板）：采用选项 B**——只建 `sync_jobs` + `juicefs_sync` 两个库，`--db mysql://...@host:3306/sync_jobs`。gate 表 `sync_records_v2_f5cdca9c` 实测自动建在 `sync_jobs` 中并正常工作（日志 `Two-layer gate enabled` 确认）。第 4.1 节与第 9 节的数据库清单已按此更新。

---

## 8. 命令速查卡

```bash
# 首次全量（注意：flags 全部放位置参数前；自建 S3 端点加 --no-https）
./juicefs sync \
  -p 50 --check-new --enable-checkpoint \
  --db mysql://syncuser:syncpass@dbhost:3306/sync_jobs \
  --db-record-status copied,skipped,failed \
  --no-https \
  /data/mydir/ s3://mybucket/prefix/

# 日常增量（脚本内）
./juicefs sync \
  --update -p 20 --check-new \
  --db mysql://syncuser:syncpass@dbhost:3306/sync_jobs \
  --db-record-status copied,skipped,failed \
  --no-https \
  /data/mydir/ s3://mybucket/prefix/

# 迁移收尾（迁移期间源仍有写入时）
# 把上面的增量命令原样再跑一次即可（开 --db 时第一层 gate 命中直接跳过，成本很低）；
# 想先看差异就跑 --scan。--double-check 已移除，不要再加。

# 定期/按需全量校验（注意：开 --db 时 gate 第一层在校验之前，旧 mtime 陷阱抓不到；
# 要抓必须去掉 --db 跑，或删 gate 记录，或 --force）
./juicefs sync --check-all -p 20 --db ... /data/mydir/ s3://mybucket/prefix/

# 只扫描不传输（验收核对）
./juicefs sync --scan --db ... /data/mydir/ s3://mybucket/prefix/
```


---

## 附录：模拟测试实录（2026-11-26）

**环境**（全部本机原生运行，未用 Docker）：

- MySQL 9.6：隔离实例，端口 13306，socket `/tmp/jfs-test/mysql/mysql.sock`，预建 `sync_jobs`/`juicefs_sync` 两库（DSN 指向 `sync_jobs`，gate 表落在其中——即"选项 B"）
- MinIO ×2：实例一 `127.0.0.1:19000`（备用），实例二 `127.0.0.1:19002`（本次目标），桶 `testbucket`
- 测试数据：`/tmp/jfs-test/src/` 下 30 个文件（120K，含两层目录）
- 命令统一格式：`./juicefs sync [flags...] /tmp/jfs-test/src/ s3://admin:password123@127.0.0.1:19002/testbucket/prefix/`（flags 前置 + `--no-https`）

**Run 1 — 首次全量**：`Found 30, copied 30 (7.55 KiB), checked 30, failed 0`。
`sync_jobs` 库中自动出现表 `sync_records_v2_f5cdca9c`（gate 表，名称为 src/dst hash 自动生成），30 行 `status=success`，`source_mtime` 与源文件秒级一致，`source_size` 正确，**`target_size` 恒为 0**（成功记录不写目标大小，仅第二层 skip 才写）。明细表 `juicefs_sync.objects_127_testbucket_prefix_20261126112111435196` 30 行全 `copied`，`source_mtime` 列为 NULL（仅 scan 模式填充）。

**Run 2 — 增量（5 项变异）**：

| 操作 | 结果 | 结论 |
|---|---|---|
| fileA01 同大小(22B)改内容、mtime 更新 | 重传 ✅ | mtime 机制抓到同大小变化 |
| fileB01 改内容+大小变化 | 重传 ✅ | — |
| fileA99 新增 | 上传 ✅，gate 表新增记录 | — |
| fileA05 源上删除 | S3 原样保留 ✅，计为 `extra`（未删除） | 零删除语义实测成立 |
| fileA02 同大小改内容但 `touch` 改回旧 mtime | **未重传，S3 仍是旧内容** | 旧 mtime 陷阱实测成立 |

Run 2 汇总：`Found 31, copied 3, skipped 27, extra 1, failed 0`。gate 表中 fileA01 的 `source_mtime` 刷新为新时间、fileA02 保持旧值不变。

**Run 3 — 带 `--db` + `--check-all`**（想兜底抓 fileA02）：`copied 0`，fileA02 仍未被抓。原因：**gate 第一层跳过发生在列举阶段，早于任何校验逻辑**——`--check-all` 只作用于通过 gate 的对象。

**Run 4 — 去掉 `--db` + `--check-all`**：日志 `Checked dirA/fileA02.txt OK (but NOT equal)`，`copied 1`，S3 上 fileA02 变为新内容 ✅。

**重要推论**：`--db`（gate）开启时，`--check-all` 也无法捕获"保留旧 mtime 的内容变更"。要抓这种变更只有三条路：① 去掉 `--db` 跑 `--check-all`；② 删除 gate 表中对应记录后重跑；③ `--force`。本方案信任 mtime（已确认应用会更新 mtime），日常无需处理；若未来引入"保留 mtime"的写入路径，按上述三条路兜底。

**实测发现的运维细节**：

1. FATAL 退出的任务（如启动期配置错误）在 `sync_jobs` 中残留 `status=running`、`end_time=NULL`，并留下一张空 `objects_` 明细表——定期清理此类僵尸记录；
2. 日志出现 `Two-layer gate enabled with table: xxx` 才说明 gate 真正挂载（`--db` 只代表"尝试开启"）；
3. `--db-record-status copied,skipped,failed` 不含 `extra`，源上删除的文件不会出现在明细表（只在日志汇总里计数）。
4. **明细表的 `source_mtime`/`target_mtime` 两列仅 `--scan` 模式填充**（从两端 List 元数据取值）；普通同步的写入函数签名不含 mtime 形参（`pkg/sync/sync.go:881`），这两列恒为 NULL——正常同步的 mtime 档案看 gate 表 `sync_records_v2.source_mtime`。
5. **scan 模式使用独立数据库**：汇总进 `scan_jobs`，明细进 `scan_sync`（与普通同步的 `sync_jobs`/`juicefs_sync` 分开），查询时勿找错库。scan 的 `missing` 包含目录条目（未加 `--dirs` 时同步不建目录标记）。
