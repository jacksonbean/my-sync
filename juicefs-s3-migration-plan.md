# JuiceFS → S3 数据迁移与持续同步方案

> 基于 `juicefs sync`（sync-only fork）的 TB 级文件迁移 + 日常增量同步落地方案。
> **本版基于最新代码（`d7c8bcb`）于 2026-12-11 重新实测**，取代 2026-11-26 版。
> 所有结论均已对照源码并在本机模拟环境（MySQL 26.10 + MinIO）验证，测试实录见[附录 A](#附录-a模拟测试实录2026-12-11)。
>
> **部署形态：`juicefs.exe` 跑在 Windows 本机，源是本地目录（NTFS）**。
> Windows 特有的前提修正、编译方式与边界见 [7.5 Windows 源端](#75-windows-源端)。
> ⚠️ 附录 A 的实测是在 macOS 上做的；**Windows 侧只验证到「交叉编译通过 + 代码路径确认覆盖」，未实机跑过**。

---

## 0. 相比 2026-11-26 版的变更

上一版有 9 处已经和代码或实际部署对不上，其中 3 处会直接导致照抄失败：

| # | 旧版说法 | 现在的实际情况 | 影响 |
|---|---------|---------------|------|
| 1 | 只建 `sync_jobs` + `juicefs_sync` 两个库，DSN 指向 `sync_jobs`，gate 表落在其中 | gate 表**恒在硬编码的 `juicefs_gate` 库**，DSN 里的库名完全不生效；程序自动建出 3 个库 | 建库清单要改 |
| 2 | DSN 指向不存在的库时 gate 建表失败、**静默降级**为无门卫 | gate 库由程序自建；**权限不足一律致命报错**（不再静默降级） | 排障思路要改 |
| 3 | 多处用 `--force` 强制覆盖 | **`--force` 这个 flag 不存在**，只有 `--force-update` | 照抄会直接 `flag provided but not defined` |
| 4 | FATAL 退出的任务在 `sync_jobs` 残留 `status=running`、`end_time=NULL` | 已修复：现在正确记 `failed` 并写 `end_time`（空明细表仍会留下） | 清理脚本可简化 |
| 5 | `--check-all` 无法捕获「保留旧 mtime 的内容变更」 | **本版已修复**：`--check-all` 会自动关闭本轮两层 gate，同大小 + 保留 mtime 的变更也能逐对象校验出来（无需去掉 `--db` 或删 gate 记录）；`--gate=on` 与 `--check-all` 互斥 | 兜底策略可恢复 |
| 6 | 无 | **新增 `src_updated`**：源端 mtime 未变但 size 变了 → 不复制 + 落库 + 退出码非 0 | 新增运维流程 |
| 7 | 无 | **新增收尾 INFO**：第一层快速路径跳过的对象数（内容一致性本次未验证） | — |
| 8 | 行号引用 `sync.go:1848-1862` 等 | 代码已变动，行号失效 | 本版不再引用行号 |
| 9 | 源端按 Linux/macOS 假设，「应用写文件时 mtime 会更新」一句带过 | **源端是 Windows NTFS**：mtime 前提需三点修正（句柄关闭才保证准确、文件隧道不影响 mtime、保留时间戳的写入在 Windows 上是常态） | 见 [7.5](#75-windows-源端) |

---

## 1. 需求与结论

**需求**：应用通过指定文件目录，将文件系统内的文件传到指定 S3；文件名不变但内容可能变化；需要可追溯每次同步了哪些文件。

| 问题 | 结论 |
|---|---|
| 能否实现 | ✅ `juicefs sync` 就是为「任意目录 → S3」设计的 |
| 内容变了会漏传吗 | 默认按**大小**判断会漏（同大小内容变化）；用 `--update`（mtime 判断）即可覆盖 |
| TB 级怎么做 | 首次全量 + 周期增量；日常增量用 `--update`，不要常态化 `--check-all` |
| 源文件删除会删 S3 吗 | **不会**。默认零删除，S3 端永久保留（符合「可恢复」诉求） |
| 怎么审计 | `--db` 落 MySQL，每次运行一条任务记录 + 每文件明细 |
| MySQL 建几个库 | **三个**：`sync_jobs` + `juicefs_sync` + `juicefs_gate`，**全部由程序自动创建**，DSN 里的库名不起作用 |

---

## 2. 关键机制（决策依据）

### 2.1 默认增量判断的坑：只看大小

未启用 gate（不带 `--db`）时的判断逻辑：

- **默认**：源与目标大小不同 → 覆盖；**大小相同 → 直接跳过**。同名同大小但内容变化 → **会漏传**。
- `--update` / `-u`：源 mtime 晚于目标 → 覆盖（依赖 mtime 可信）。
- `--check-all`：大小相同的也**逐字节比对**（两端分片并行读），不一致才重传。最稳但代价高。
- `--force-update`：全量覆盖（注意：**没有 `--force`**）。

| 方式 | 判断依据 | 抓「同大小内容变化」 | 开销 |
|---|---|---|---|
| 默认 | 大小 | ❌ | 最小 |
| `--update` | mtime | ✅（mtime 随内容更新时） | 极小（仅 Head/列举） |
| `--check-all` | 大小 + 逐字节比对 | ✅ | 高（未变文件也要两端各读一遍） |
| `--force-update` | 无（全传） | ✅ | 最大 |

**本方案选择 `--update`**：应用写文件时 mtime 会更新。Windows NTFS 同样成立，但有三点修正
（写句柄关闭后才保证准确 / 文件隧道不影响 mtime / 保留时间戳的写入在 Windows 上是常态），
详见 [7.5 Windows 源端](#75-windows-源端)。

### 2.2 mtime 的语义（S3 侧）

- mtime = Linux 文件系统的 `st_mtime`（内容修改时间），区别于 ctime（元数据变化）和 atime（访问时间）。
- 本 fork 的 S3 后端**未实现 `Chtimes`**：上传到 S3 后对象的 mtime 是**上传时刻**，不是源文件时间。
  （已核实：实现 `MtimeChanger` 的后端只有 `file` / `cifs` / `nfs` / `gluster` / `hdfs` / `sftp` / `prefix`，
  对象存储族一个都没有。）
- `--update` 逻辑依然自洽：内容变 → 源 mtime 晚于上次上传时间 → 覆盖；未变 → 早于 → 跳过。
- **盲区**（本版更新）：刻意保留旧 mtime 的写入方式（`cp -p`、解 tar 带 `-p` 等）会被 `--update` 跳过。
  现在分两种情况：
  - **大小也变了** → 启用 `--db` 时会被 `src_updated` 抓到（不复制，但告警 + 落库 + 退出码非 0）；
  - **大小没变**（同长度原地改写）→ **任何自动机制都抓不到**，只能用 `--check-all` 兜底
    （它会自动关闭本轮两层 gate，见 4.4）。

### 2.3 `--check-new`：传后校验

- 含义：**本次新上传**的文件，传完后从 S3 回读，与源算 CRC32 比对，不一致记 failed。
- 源端校验和在上传流中顺带计算（零额外 I/O）；目标端并行分片回读，速度 ≈ 同等数据量的 S3 下载。
- 与文件筛选无关——传哪些仍由 `--update` 等决定。
- 首次迁移时所有文件都是新上传，是唯一需要端到端完整性担保的时刻，**必开**；日常增量只校验变化的少量文件，建议常开。
- 三兄弟区分：`--check-new` 校验本次新传的；`--check-all` 校验全部（含未变）；`--check-change` 传完确认源在传输中未被改。

### 2.4 `--db`：审计 + 双层 gate

`--db mysql://user:pass@host:3306/<任意库名>`（**库名不起作用**，见下）会让程序自动建出三个库并启用双层 gate：

| 库 | 表 | 内容 |
|----|----|------|
| `sync_jobs` | `sync_jobs` | 每次运行一行：job id、源/目标 URL、起止时间、6 个计数、状态 |
| `juicefs_sync` | `objects_<job_id>` | **每次运行新建一张表**：每个对象的 key、size、status、error_msg、起止时间 |
| `juicefs_gate` | `sync_records_v2_<hash>` | **跨运行复用**：每个 key 一行，记上次成功同步时源端的 mtime/size |

> 完整表结构、字段含义、命名规则见 [README 的 MySQL 数据表详解](README.md#mysql-数据表详解)。

- `--db-record-status` 控制明细表记录哪些状态，**默认只记 `copied,failed`**；
  本方案显式指定 `copied,skipped,failed`。
  **例外**：`dst_missing` 与 `src_updated` 始终绕过白名单落库。
- **双层 gate**（设 `--db` 自动启用）：
  - **第一层**：拿 gate 记录比对当前 listing 的 mtime + size，都没变 → 直接跳过，**零额外 S3 API 调用**；
  - **第二层**：只有第一层放行的对象才 Head 目标端裁决（目标 mtime ≥ 源 → 跳过保护目标）；
    用的是实时 `Head` 而非 listing 快照，Head 重试后仍失败按 failed 处理并拒绝覆盖（退出码非 0）。
  - gate 表名由 src/dst 自动决定（`sync_records_v2_<md5(src|dst)[:8]>`），同一对源目恒定，跨运行共享；
    `--db`（及 gate）当前与 `--worker`/`--manager` 互斥。
- **权限语义（重要，与旧版不同）**：账号没有建库/建表/读写权限时**一律致命报错**，
  只有「没有建库权限但库已存在且账号能访问」才打 WARNING 继续。
  非权限类失败（如 MySQL 不可达）在 `--gate auto`（默认）下才降级为无 gate 并告警；
  `--gate on` 则一律致命。

### 2.5 删除语义（重要）

- 所有删除逻辑由 `--delete-dst`、`--delete-src-after` 两个开关显式打开
  （`--delete-src` 与 `--perms` 已移除；传旧参数会直接报 unknown flag）。
- **不带这些参数 = 零删除**。源文件删除后，下次同步只是「列举不到」，S3 副本原样保留——正是「可恢复」诉求。
- 同名文件在源上重建后，mtime 是新的，会重新上传覆盖 S3 旧版本（符合恢复语义）。
- `deleted` 只是 DB 记录的过滤词，不用删除参数就永远不会出现；本方案不使用任何 `--delete-*`。
- 衍生影响：S3 只增不减，存储量持续累积（备份语义，非镜像语义）。

### 2.6 `src_updated`：源端保留 mtime 覆盖（新增）

**场景**：源端文件被保留 mtime 的方式覆盖（`cp -p` / `rsync -t` / `touch -r` / tar 解压），
**且大小变了**。旧版会静默漏同步；现在第一层 gate 会判定为 `src_updated`：

| 行为 | 说明 |
|------|------|
| **不复制** | 目标端可能已被应用改写，自动覆盖一旦判错就是静默毁数据 |
| 写 gate 表 | `status='src_updated'`，**保持上次成功同步的 `source_mtime`/`source_size`**（让告警持续到问题被解决） |
| 写明细表 | `status='src_updated'`，绕过 `--db-record-status` 白名单 |
| 收尾告警 | WARNING：全量数量 + 前 20 个样本（key、源大小变化） |
| **退出码非 0** | job 记 `failed`——收尾告警只在有人读日志时可见，退出码是 nohup/cron 唯一可靠的信号 |

**处置流程**：

```sql
-- 1. 拿到清单
SELECT `key`, source_size, error_msg FROM juicefs_gate.sync_records_v2_<hash>
WHERE status = 'src_updated';
```

```bash
# 2. 人工确认目标端确实是旧副本（不是应用写进去的新数据）后，只对这些 key 强制覆盖
mysql -N -e "SELECT \`key\` FROM juicefs_gate.sync_records_v2_<hash> WHERE status='src_updated'" > resync.txt
./juicefs sync --files-from resync.txt --force-update ... SRC DST
```

> ⚠️ **不要直接全量 `--force-update`**——那会覆盖应用写进目标端的所有数据。

**残留盲区**：mtime 和 size **都**没变（同长度原地改写）时，listing 层面没有任何信号，
第一层会直接跳过。收尾会打印一行 INFO 告知快速路径跳过了多少对象，但**不逐条列出**
（那等于列出全部已同步对象）。需要内容校验时用 `--check-all`；它会自动关闭本轮两层 gate（见 4.4）。

---

## 3. 架构

```
应用写文件 (/data/mydir, mtime 随内容更新)
        │
        ▼
┌─ juicefs sync ────────────────────────────────────────┐
│ 首次全量 → 周期增量（cron + flock）                     │
│ --update 增量判断 + 双层 gate（DB 记录 mtime + size）   │
│ --check-new 传后 CRC32 校验                             │
│ --db 结果落 MySQL（审计 + 失败清单 + src_updated 告警）  │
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
# 1. 编译（Linux/macOS）
cd <本仓库> && make          # 产出 ./juicefs

# 1'. 编译（Windows 本机部署，源是本地目录）—— 注意必须加 -tags nogspt，见 7.5
cd <本仓库>
GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -tags nogspt -o juicefs.exe .
#    不加 nogspt 会直接失败：gspt（改进程标题的 CGO 库）没有 Windows 版本

# 2. MySQL：**不需要预先建库**。程序会自己建出 sync_jobs / juicefs_sync / juicefs_gate
#    三个库（DSN 里的库名不起作用）。
#    账号没有 CREATE DATABASE 权限时，才需要 DBA 预建这三个库；
#    若用 --scan / --scan-single 验收，程序另自动建 scan_jobs/scan_sync（或 single_scan_*）。

# 3. S3 凭证（推荐环境变量，勿写命令行）
export AWS_ACCESS_KEY_ID=xxx
export AWS_SECRET_ACCESS_KEY=xxx

# 4. 运行机建议与 S3 同 region，走内网
```

S3 账号所需权限：`s3:ListBucket`、`s3:PutObject`、`s3:GetObject`（校验回读用）。

### 4.2 首次全量迁移（执行一次）

> ⚠️ **三个格式硬要求**（2026-12-11 复测确认仍然成立）：
> 1. **flags 必须全部放在 SRC/DST 两个位置参数之前**——否则报
>    `This command accept at most 2 arguments but got [...]`；
> 2. **SRC 与 DST 结尾的 `/` 必须一致**（都带或都不带），否则报
>    `SRC and DST should both end with path separator or not!`；
> 3. 非 AWS 的自建 S3 端点（MinIO/Ceph 等）会被默认探测成 https，需显式加 `--no-https`——
>    否则报 `http: server gave HTTP response to HTTPS client` 并 FATAL。
```bash
 nohup ./juicefs sync  --no-https  -p 50 --check-new --enable-checkpoint --db "mysql://root:jfsRoot2026@127.0.0.1:13310/" --db-record-status copied,skipped,failed  file:///tmp/jfs-plan-test/ s3://minioadmin:minioadmin@127.0.0.1:19010/verify/new/ &
```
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
- 连接串格式：AWS 用 `s3://bucket.s3.region.amazonaws.com/prefix/`；
  自建端点用 path-style `s3://AK:SK@host:port/bucket/prefix/`。

### 4.3 日常增量同步
```bash
nohup ./juicefs sync  --no-https --update  -p 50 --check-new --db "mysql://root:jfsRoot2026@127.0.0.1:13310/" --db-record-status copied,skipped,failed  file:///tmp/jfs-plan-test/ s3://minioadmin:minioadmin@127.0.0.1:19010/verify/new/ &
```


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

要点：

- 每次运行幂等；有 failed 下次运行自动补（gate 记录非 success 会重新进入同步）。
- 日志按次切分，与 DB 一次一行的 `sync_jobs` 对应（日志头有 `Syncing to db with job ID: xxx`）。
- **退出码非 0 的三种情况**（脚本要把它们和「真失败」区分开处理）：
  有 failed / lost 对象、有 `dst_missing`、有 `src_updated`。后两者**不是传输失败**，
  是「有对象需要人工确认」，需要走 2.6 / 6 的流程。

### 4.4 定期全量校验（抓同长度原地改写）

本版行为：**`--check-all` 会自动关闭本轮两层 gate**（`--gate=on` 与 `--check-all` 组合会直接报错），
走与 `--gate=off` 相同的无门卫比较/校验逻辑。因此带 `--db` 也能让 `--check-all` 真正校验所有对象，
不会再出现「gate 在列举阶段就把对象跳过、校验根本没执行」的旧问题。

可直接运行（`--db` 可保留，用于记录明细；本轮不写 gate 表）：

```bash
# 带 --db 也可以：--check-all 自动关闭 gate，明细仍落 MySQL
./juicefs sync --db mysql://root@127.0.0.1:3310 --check-all -p 20 --no-https /data/mydir/ s3://mybucket/prefix/

# 或者去掉 --db（不写任何 DB / gate）
./juicefs sync --check-all -p 20 --no-https /data/mydir/ s3://mybucket/prefix/
```

`--force-update` 全量覆盖仍可用（代价最大，且会覆盖目标端应用写入的数据）。

---

## 5. 审计与监控

### 5.1 SQL 查询

```sql
-- 每次运行汇总（按 id 排序：start_time 只有秒精度，同秒两次运行会撞）
SELECT id, start_time, end_time, total_objects, copied_objects,
       skipped_objects, failed_objects, total_bytes, status
FROM sync_jobs.sync_jobs ORDER BY id DESC;

-- 某次传了哪些（表名 = objects_<job id>，在 juicefs_sync 库）
SELECT source_key, size, status, start_time, end_time
FROM juicefs_sync.objects_mybucket_prefix_20261125093012000001 WHERE status = 'copied';

-- 失败清单
SELECT source_key, error_msg FROM juicefs_sync.objects_mybucket_prefix_xxx WHERE status = 'failed';

-- 源端已更新但没同步（需人工确认后补）
SELECT `key`, source_size, error_msg, updated_at
FROM juicefs_gate.sync_records_v2_<hash> WHERE status = 'src_updated';

-- 源目已分叉（目标端被应用改写，被第二层保护跳过）
SELECT `key`, source_size, target_size FROM juicefs_gate.sync_records_v2_<hash>
WHERE status = 'skipped' AND diff = 1;

-- 目标端被外部删除、没自动补复制
SELECT source_key, error_msg FROM juicefs_sync.objects_<job_id> WHERE status = 'dst_missing';
```

### 5.2 日志排障

```bash
ls -t /opt/juicefs/logs/ | head -1                        # 最近一次日志
grep -iE "fail|don't match" /opt/juicefs/logs/sync-incr-xxx.log
grep "job ID" /opt/juicefs/logs/sync-incr-xxx.log         # 反查 DB job
grep -E "src-updated|dst-missing" /opt/juicefs/logs/sync-incr-xxx.log
```

### 5.3 指标

`--metrics`（默认 `127.0.0.1:9567`）暴露 `juicefs_sync_*` 指标：copied/skipped/failed 对象数与字节数，接 Prometheus 看趋势。

---

## 6. 异常处理速查

| 情况 | 做法 |
|---|---|
| 任务中断 | 原命令重跑，checkpoint 续传 |
| 个别文件 failed | 重跑自动修复；查 `--db` 的 error_msg |
| 日志出现 `src-updated: N` 且退出码非 0 | 查 gate 表 `status='src_updated'`，确认目标端是旧副本后用 `--files-from` + `--force-update` 补（见 2.6） |
| 日志出现 `dst-missing: N` | 目标端对象被外部删除；确认是业务主动删除还是意外，要补就 `--force-update` |
| 怀疑漏传（人工拷入带旧 mtime 的文件） | 大小变了会被 `src_updated` 抓到；**大小没变**只能按 4.4 跑 `--check-all` |
| 想确认两端一致 | `./juicefs sync --scan SRC DST --db ...`（只对比不传输，落 `scan_jobs`/`scan_sync`） |
| 想推倒重来 | `--checkpoint-force-reset` |
| S3 端清理历史文件 | 手动删，同步任务不会误传回去（除非反向同步） |

---

## 7. 注意事项与边界

1. **mtime 是本方案的信任基石**：应用写文件必须更新 mtime。保留旧 mtime 的写入路径
   现在分两档：大小变了有 `src_updated` 兜底，**大小没变只能靠 `--check-all` 定期兜底**。
   ⚠️ **源端是 Windows NTFS 时这条要按 [7.5](#75-windows-源端) 修正后再理解**——
   尤其「保留时间戳的写入」在 Windows 上（`robocopy` 默认行为）是常态而非例外。
2. **S3 存储只增不减**：备份语义，留意存储用量增长。
3. **`--db` 与双层 gate 绑定**：不用 `--db` 就没有 gate（仍有 `--update` 逻辑，只是未变文件会多发 Head）。
4. **MySQL 可用性**：非权限类失败时 gate 会降级为无 gate 并告警，同步本身不受影响，但审计记录会缺失
   ——建议给 DB 也做监控。**权限类失败则是致命的**，不会静默降级。
5. **cron 不要用 nohup**：无终端环境天然免疫 SIGHUP；按次切分日志靠脚本实现。
6. **凭证不落命令行**：用环境变量或 `~/.aws/credentials`。
7. **checkpoint 文件名含配置哈希**（含 `--check-all` / `--check-new` / `--update` / `--start` 等）：
   **改了这些 flag 就换了一个 checkpoint 文件**，旧的那个会留在桶里并被后续运行计为 `extra`。
   另外 `src_updated` / `dst_missing` / 失败时 checkpoint **保留不删**，桶里会残留 checkpoint 文件——
   定期检查桶根有没有 `.juicefs-sync-checkpoint.*.json`。未解决的 `src_updated` / `dst_missing`
   key 会记入 checkpoint 并在续跑时重新判定；`--dry` 不读取/写入/删除 checkpoint。
8. **明细表不自动清理**：每次运行新建一张 `objects_<job_id>`，迁移几十轮后会累积大量表，需自行归档。
   清理时**不要删 gate 表**（`juicefs_gate.sync_records_v2_*`），它是增量判断的事实来源。
9. **FATAL 退出的 job 现在会正确记 `failed` 并写 `end_time`**（旧版会残留 `running`），
   但**空的 `objects_` 明细表仍会留下**——定期清理 0 行的明细表。

### 7.1 TDSQL 兼容性

**问：支持 TDSQL 吗？** 支持。DB 层驱动为标准 `go-sql-driver/mysql`，走 MySQL 协议；
用到的语法（`ENGINE=InnoDB`、`utf8mb4`、`AUTO_INCREMENT`、`DATETIME`、`UNIQUE KEY`、
批量 `IN` 查询、`ON DUPLICATE KEY UPDATE`）TDSQL 全部兼容。

三个实操注意点：

1. **库由程序自建**：三个库（`sync_jobs` / `juicefs_sync` / `juicefs_gate`）都不依赖 DSN 库名。
   账号有建库权限就无需干预；没有则需 DBA 预建这三个库。
2. **分布式 TDSQL 的 shardkey 约束**：程序自动建表的默认 DDL 未考虑 shardkey（唯一键必须包含 shardkey）。
   若使用分布式版（非 TDSQL-C/单机版），建议把建表语句给 DBA 手工建好——程序用
   `CREATE TABLE IF NOT EXISTS`，表已存在会跳过。gate 表的参考 DDL 见
   [README 的 MySQL 数据表详解](README.md#mysql-数据表详解)，可按 `key_hash` 做 shardkey。
   TDSQL-C / 单机版无此问题。
3. **表数量增长**：每运行一次建一张明细表（表名 = job id）。增量频率建议 30 分钟～1 小时起，
   并定期归档清理旧明细表。

**验证**：小规模试跑一次，日志出现 `Two-layer gate enabled with table: sync_records_v2_xxx (database: juicefs_gate)`
且该库中有记录，即全链路通。

### 7.2 可以不用 `--db` / gate 吗？

**问：对象不到 50 万，不想要 gate 表，每次直接迁，有啥影响？**

可以不要。gate 跟随 `--db` 自动启用，表名由 src/dst 自动决定（`--gate-table` 已删除，
不存在「自定义表名」这回事）；不要 gate 的唯一办法是不带 `--db`（或显式 `--gate off`）。

关键事实：本 fork 每次同步本来就是**两端全量列举 + 内存归并比对**——目标端 mtime/size 从 S3
列举响应免费获得，逐 key 做 `--update` 判断，**本来就不发逐对象 Head**；且 dst 全量列举无论如何
都会执行，gate 也省不掉。50 万对象时每次运行的成本：源目录遍历 + S3 全量列举（≈500 次
ListObjects，数十秒）+ 变化文件的上传与回读校验——**有无 gate 相同**。gate 唯一额外贡献是
每次约 1000 次批量 DB 查询 + 变化对象的 upsert。

**结论**：对象 < 50 万且不要求结构化审计时，可去掉 `--db`（连带没有 gate），日志 + Prometheus
指标足够。若保留 `--db`（生产环境建议保留以获审计能力），gate 视为附带即可。
比 gate 更影响开销的是同步频率：每次运行都有一次全量列举，变化不频繁时应拉长周期（如 1 小时）。

> ⚠️ 但去掉 `--db` 就**失去了 `src_updated` 检测**——保留 mtime 且大小变化的覆盖会重新变成静默漏传。

### 7.3 开启 gate 后的实际影响

**问：确认 `--db` 默认开启 gate？开启后有什么影响？**

是，`--db` 在非 scan 模式下自动启用双层 gate。

开启后的影响：

1. **增量判断规则被替换**：第二层只比 mtime（目标 mtime ≥ 源 → 跳过保护目标；否则覆盖），
   不再比大小——相当于强制 mtime 语义，即使忘加 `--update` 也能抓到「同大小内容变化」。
   `--force-update` 时 gate 整体旁路。
2. **每次运行新增成本**：每 500 key 一批的 gate 查询（50 万对象约 1000 次批量 IN 查询）+
   变化/成功对象的 upsert（异步批量刷盘，不阻塞传输）；S3 请求数与流量不变。
3. **失败自愈更明确**：DB 记录为 failed 或缺失 → 第一层放行重试。
4. **新增 `src_updated` 检测**：保留 mtime 但大小变化的覆盖不再静默（见 2.6）。
5. **注意**：① 多机并发跑同一同步天然共享 gate 记录（表名由 src/dst 决定）；
   ② 清理审计明细表时勿删 gate 表；③ `src_updated` / `dst_missing` 会让退出码非 0。

### 7.4 周期同步时 gate 能省掉全量列举吗？

**问：每次指定 `--update --check-new`，是每次全量 ListObjects 后按 mtime 识别，还是走 gate 只看变化的？**

是前者：每次运行都全量列举两端（源遍历 + 目标 ListObjects 无条件执行），gate 不参与列举阶段。
完整流程：① 全量源遍历 → ② 全量 S3 列举（50 万对象 ≈ 500 次翻页，数十秒）→ ③ 批量查 gate 表，
mtime+size 未变直接跳过 → ④ 变化的才上传 + `--check-new` 回读 → ⑤ gate 记录 upsert。

即：**元数据列举永远是全量的，数据流量永远是增量的**（只有变化的文件会上传）。
50 万对象下每次运行固定成本约几十秒，S3 列举 API 费用可忽略；同步周期取决于
「愿意每次付几十秒列举换多高的实时性」，变化不频繁时 1 小时一次与 10 分钟一次对 S3 效果相同。

### 7.5 Windows 源端

本方案的实际部署形态：**`juicefs.exe` 跑在 Windows 本机，源是本地目录（NTFS）**，目标是 S3。

#### 支持性：支持

代码里有一整套 Windows 专门分支，不是「能编译但没适配」：

| 位置 | 作用 |
|---|---|
| `cmd/sync.go` `isFilePath` | 识别盘符路径 `C:\...`（Windows 上 `C:` 不会被误判成 scheme） |
| `cmd/sync.go` 位置参数处理 | 本地路径的 `\` 统一归一化成 `/` |
| `cmd/sync.go` `createSyncStorage` | Windows 路径转成 `file:///C:/a/b/c` |
| `pkg/object/file.go` `newDisk` | 剥掉前导 `/`，还原成 `C:/a/b/c` |
| `pkg/object/file_windows.go` | 平台专有实现：`getOwnerGroup` 返回空、`Chtimes` 走 `os.Chtimes` |
| `pkg/sync/sync.go` `parseRule` | `--include` / `--exclude` 规则的 `\` 转 `/` |

`pkg/sync` 里没有平台特化文件，也没有 unix-only 的硬依赖（只有 `syscall.SIGINT/SIGTERM` 和
`EAGAIN/EINTR/EBUSY/ETIMEDOUT/EIO` 这几个 Windows 上同样有定义的常量）。

**编译（重要）**：Makefile 的 `juicefs.exe` 目标依赖 mingw + WinFsp SDK，且**没写 `nogspt`**。
实测最简做法是关掉 CGO 并加 `nogspt`：

```bash
GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -tags nogspt -o juicefs.exe .
```

不加 `-tags nogspt` 会直接编译失败：

```
github.com/erikdubbelboer/gspt: build constraints exclude all Go files in .../gspt@v0.0.0-...
```

gspt 是改进程标题的 CGO 库，没有 Windows 版本；仓库里已有 `//go:build nogspt` 的 noop 实现
（`pkg/utils/proc_title_noop.go`），加 tag 即绕开。2026-12-11 在 macOS 上交叉编译通过，
产出 131 MB 的 `PE32+ executable (console) x86-64`，内含 `--force-update` / `--enable-checkpoint`
等 sync 专有 flag。

> **不要被官方文档误导**：JuiceFS 官方的「Windows 客户端使用说明」讲的是**挂载（mount）**——
> Beta 阶段、依赖 WinFsp、已知问题（Close-Open 一致性、ACL 转换、只读/隐藏属性）全是挂载相关的。
> `sync` 不挂载文件系统，**不需要装 WinFsp**，那些问题不适用。

> ⚠️ **未实机验证**：以上只到「交叉编译通过 + 代码路径确认覆盖」。第一次上真机请先拿小目录试跑，
> 确认 listing / mtime / gate 落库三项都正常，再上全量。

#### 路径写法

直接用本地路径即可，**不需要 `cifs://`**（那是 juicefs 跑在 Linux、源是 Windows 共享盘时才用的）。

```powershell
.\juicefs.exe sync --update -p 20 --check-new `
  --db "mysql://syncuser:syncpass@dbhost:3306/sync_jobs" `
  --db-record-status copied,skipped,failed `
  --no-https `
  C:/data/mydir/ s3://mybucket/prefix/
```

- `C:/data/mydir/` 和 `C:\data\mydir\` 都能用（程序会归一化），但**尾斜杠硬要求不变**：
  SRC 和 DST 必须同时带或同时不带。
- flags 仍然必须全部放在两个位置参数之前。
- **不要用 UNC 路径**（`\\server\share\dir\`）。代码路径上 root 会被归一化出 `//` 前缀，
  而 `List` 里用 `path.Join` 拼出的路径会把连续斜杠折叠成 `/`，两者前缀对不上，
  **推断会列举不到任何对象**（未实机验证）。共享盘请先 `net use Z: \\server\share` 映射成盘符再用。

#### mtime 前提的三点修正

2.1 的「应用写文件时 mtime 会更新」在 NTFS 上成立，但有三点必须知道：

1. **时间戳只保证在写句柄关闭后正确**。微软原文：*"The only guarantee about a file time stamp is
   that the file time is correctly reflected when the handle that makes the change is closed."*
   → 被应用**持续打开、不断追加写**的文件（日志、数据库文件），sync 读到的 mtime 可能滞后。
   这类文件要么避开写入高峰，要么确认应用写完即关闭句柄。

2. **文件隧道（file system tunneling）不影响 mtime** ✅。这个 Windows 特性在「删除或重命名后
   约 15 秒内重建同名文件」时，会把旧文件的**创建时间**和 8.3 短名映射沿用给新文件，
   但**不保留最后写入时间**。所以应用常见的 safe-save（写临时文件 → 删原文件 → 重命名覆盖）
   之后 mtime 依然是新的，本方案的前提不受影响。

3. **Windows 上「保留时间戳的写入」远比 macOS/Linux 常见**：`robocopy` 默认 `/COPY:DAT` 就保留
   时间戳，备份软件、部分同步客户端也一样。这正是 `src_updated` 要抓的场景——
   **在本场景里它不是边缘情况，是常态**，必须配 `status='src_updated'` 的监控告警（查询见 5.1）。

另外 gate 比较前会把 mtime **截断到秒**（`pkg/sync/gate.go` 的 `Truncate(time.Second)`，
因为 `source_mtime` 列是 `DATETIME`）。NTFS 精度是 100ns，但截断之后：

- 同一秒内改写 + **大小变了** → `src_updated` 抓到 ✅
- 同一秒内改写 + **大小没变** → 漏（2.6 的残留盲区，只能靠 4.4 的 `--check-all`）

#### 其他 Windows 特有边界

- **大小写不敏感**：NTFS 默认不区分大小写，S3 key 区分。把 `a.txt` 改名成 `A.TXT` 在 Windows 上是
  同一个文件，但 S3 上会变成两个 key——旧的变 `extra`，新的当新文件上传。源目录里若存在
  仅大小写不同的同名文件，行为不可预期。
- **文件独占锁**：被应用以独占方式锁住的文件读不了，会记 `failed`（macOS/Linux 上很少遇到）。
  日志里有对应 error_msg，重跑时若锁已释放会自动补上。
- **长路径**：Windows 传统 `MAX_PATH` 260 字符。深层目录 + 长中文文件名（UTF-8 每字 3 字节）
  容易超限，同步会报路径错误。
- **符号链接 / junction**：源目录里的链接按 `followLink` 逻辑处理，Windows 上建议直接
  `--exclude` 掉，避免 junction 造成循环遍历或重复上传。
- **调度**：`flock` / `crontab` 那套（4.3）是 Linux 的。Windows 上用「任务计划程序」+ `.bat`，
  防重入用哨兵文件或 PowerShell 互斥量；日志按次切分同样靠脚本。
- **日志与路径**：5.2 的 `ls` / `grep` 在 Windows 上换成 `Get-ChildItem` / `Select-String`，
  或直接用 Git Bash / WSL 跑排障命令。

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

# 迁移收尾（迁移期间源仍有写入时）：把增量命令原样再跑一次
# （开 --db 时第一层 gate 命中直接跳过，成本很低）；想先看差异就跑 --scan。
# --double-check 已移除，不要再加。

# 处理 src_updated（先查清单，人工确认目标端是旧副本后）
mysql -N -e "SELECT \`key\` FROM juicefs_gate.sync_records_v2_<hash> WHERE status='src_updated'" > resync.txt
./juicefs sync --files-from resync.txt --force-update --no-https /data/mydir/ s3://mybucket/prefix/

# 定期全量校验（抓同长度原地改写）—— 必须去掉 --db，否则第一层 gate 会先跳过
./juicefs sync --check-all -p 20 --no-https /data/mydir/ s3://mybucket/prefix/

# 只扫描不传输（验收核对）
./juicefs sync --scan --db ... /data/mydir/ s3://mybucket/prefix/
```

---

## 附录 A：模拟测试实录（2026-12-11）

**环境**（全部本机原生运行，未用 Docker；**不碰用户已有的 MySQL 3307 / MinIO 9000**）：

- 代码版本：`d7c8bcb`（`go build` 产出）
- MySQL 26.10.0：隔离实例，端口 **13310**，datadir `/tmp/jfs-plan-test/mysql_data`
- MinIO：端口 **19010**，桶 `testbucket`
- 测试数据：`/tmp/jfs-plan-test/src/` 下 30 个文件（120K，含 `dirA`/`dirB` 两层目录）
- 命令统一格式：`juicefs sync [flags...] /tmp/jfs-plan-test/src/ s3://minioadmin:minioadmin@127.0.0.1:19010/testbucket/prefix/`
  （flags 前置 + `--no-https`）

### Run 1 — 首次全量

`Found: 30, copied: 30 (1.05 KiB), checked: 30, failed: 0`，exit=0。

- 日志：`Two-layer gate enabled with table: sync_records_v2_f551a4e8 (database: juicefs_gate)`
  ——**gate 表在 `juicefs_gate` 库，不是 DSN 指向的 `sync_jobs`**（旧版结论已过时）。
- 程序自动建出 3 个库：`sync_jobs` / `juicefs_sync` / `juicefs_gate`。
- gate 表 30 行全 `success`，`source_mtime` 与源文件秒级一致，`source_size` 正确，
  **`target_size` 恒为 0**（成功记录不写目标大小，仅第二层 skip 才写）。
- 明细表 `juicefs_sync.objects_127_testbucket_prefix_20261211103517686353` 30 行全 `copied`，
  **`source_mtime` / `target_mtime` 两列全为 NULL**（仅 scan 模式填充）。
- job 行 `status=completed`。

### Run 2 — 增量（5 项变异）

| 操作 | 结果 | 结论 |
|---|---|---|
| fileA01 同大小(36B)改内容、mtime 更新 | 重传 ✅ | mtime 机制抓到同大小变化 |
| fileB01 改内容+大小变化(36→51B) | 重传 ✅ | — |
| fileA99 新增 | 上传 ✅，gate 表新增记录 | — |
| fileA05 源上删除 | S3 原样保留 ✅，计为 `extra`，明细表无记录 | 零删除语义实测成立 |
| fileA02 同大小改内容但 `touch` 回旧 mtime | **未重传，S3 仍是旧内容** | 旧 mtime 陷阱实测成立 |

Run 2 汇总：`Found: 31, copied: 3, skipped: 27, extra: 1, failed: 0`，exit=0。
（与 2026-11-26 版逐项一致。）

新增收尾 INFO（旧版没有）：
```
27 object(s) were skipped by the first-layer gate (source mtime and size both unchanged
since the last successful sync). Their content consistency was NOT verified in this run:
an in-place rewrite that keeps both mtime and size is invisible at listing level.
```

### Run 2' — 保留 mtime 但大小变化（新版行为）

把 `dirA/fileA03.txt` 改成 36→52 B 并 `touch -t` 精确恢复原 mtime，再跑：

`Found: 31, skipped: 30, copied: 0, extra: 1, src-updated: 1`，**exit=1**。

```
<WARNING>: 1 object(s) changed on the source WITHOUT an mtime change (the source was
overwritten by something that preserves mtime, e.g. cp -p / rsync -t / touch -r).
They were NOT copied — overwriting the destination could destroy data written there by
the application. Query the gate table for status='src_updated' to review them, then
re-sync those keys with --files-from <list> --force-update ...
<WARNING>: First 1 of them (key, src size then -> now): [dirA/fileA03.txt (src 36 B -> 52 B)]
<FATAL>: 1 object(s) changed on the source without an mtime change and were NOT copied ...
```

核对：

- 目标端 fileA03 **仍是 36 B 旧内容**（未被覆盖）✅
- gate 表 fileA03：`status='src_updated'`、**`source_size` 保持 36**（旧值）、`diff=1`、
  `error_msg` 记录 `source size changed 36 -> 52 bytes` ✅
- 明细表有一条 `status='src_updated'`（绕过了 `--db-record-status copied,skipped,failed` 白名单）✅
- job 记 `failed` ✅
- 同批的 fileA02（同大小 + 旧 mtime）gate 记录**仍是 `success`**，未被误报 ✅

**补同步验证**：导出清单 → `--files-from resync.txt --force-update` → `copied: 1 (52 B)`、
exit=0、目标端变 52 B、gate 记录回到 `status='success'` / `source_size=52`。闭环成立。

### Run 3 — 带 `--db` + `--check-all`（旧版实测已过时；本版行为已修复）

> 旧版实测：`Found: 32, skipped: 30, copied: 0, extra: 2, failed: 0`，exit=0，fileA02 仍未被抓——
> 当时 gate 第一层跳过发生在列举阶段，早于任何校验逻辑。
>
> **本版修复**：`--check-all` 会自动关闭本轮两层 gate（`--gate=on` 与 `--check-all` 组合会直接报错），
> 带 `--db` 时也走无门卫校验逻辑，不会再被 GateSkip 短路；明细仍落 MySQL，本轮不写 gate 表。
> 本版未重跑该 MinIO 实测，行为由 `pkg/sync/gate_checkall_test.go` 单测覆盖（含
> `--force-update --check-all`）。

> `extra` 从 1 变成 2：多出来的是 Run 2' 留下的
> `.juicefs-sync-checkpoint.c51a2f34....json`。checkpoint 文件名包含配置哈希
> （含 `--check-all` / `--check-new` 等），Run 2' 用 `--check-new`、Run 3 用 `--check-all`
> → **换了一个 checkpoint 文件**，旧的那个留在桶里被计为 `extra`。见注意事项 7。

### Run 4 — 去掉 `--db` + `--check-all`（与修复后的 Run 3 等价）

日志 `Checked dirA/fileA02.txt OK (but NOT equal)`，`Found: 32, copied: 1, checked: 31`，exit=0，
S3 上 fileA02 变为新内容 ✅。（与旧版结论一致。）

### 格式硬要求复测

| 场景 | 实际输出 |
|---|---|
| flags 放在 SRC/DST 之后 | `FATAL: This command accept at most 2 arguments but got [...]` |
| SRC 无尾斜杠、DST 有 | `FATAL: SRC and DST should both end with path separator or not!` |
| 自建端点不加 `--no-https` | `FATAL: ... http: server gave HTTP response to HTTPS client` |
| 用 `--force` | `FATAL: flag provided but not defined: -force`（**只有 `--force-update`**） |

### 运维细节复测

1. **FATAL 退出的 job 现在正确记 `failed` 并写 `end_time`**（旧版会残留 `status=running`、
   `end_time=NULL`）——**已修复**。但**空的 `objects_` 明细表仍会留下**（实测 0 行）。
2. 日志出现 `Two-layer gate enabled with table: xxx (database: juicefs_gate)` 才说明 gate 真正挂载。
3. `--db-record-status copied,skipped,failed` 不含 `extra`，源上删除的文件不会出现在明细表
   （只在日志汇总里计数）——实测确认。
4. 明细表的 `source_mtime`/`target_mtime` 两列**仅 scan 模式填充**——正常同步这两列恒为 NULL，
   mtime 档案看 gate 表 `source_mtime`——实测确认。
5. scan 模式使用独立数据库：汇总进 `scan_jobs`，明细进 `scan_sync`。

---

## 附录 B：数据库与表结构

完整 DDL、字段含义、命名规则、status 取值速查、常用查询见
**[README 的「MySQL 数据表详解」](README.md#mysql-数据表详解)**。

速览：

| 库 | 表 | 生命周期 |
|----|----|----------|
| `sync_jobs` | `sync_jobs` | 每行一次运行 |
| `juicefs_sync` | `objects_<job_id>` | 每次运行新建 |
| `juicefs_gate` | `sync_records_v2_<md5(src\|dst)[:8]>` | 跨运行复用 |
