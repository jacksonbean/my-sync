# JuiceFS Sync 定制版交付指南

## —— 文件目录到 S3 的持续同步、内容变更识别与逐次可追溯审计

> **适用版本**：sync-only fork；本文已对照当前工作区代码（HEAD `93019c9` 及 2026-12-23 上线复审修复）更新
> **历史实测基线**：`0358fd7`（2026-12-15）；其中 MinIO API 次数只代表该历史版本，当前行为以本文修正说明为准
> **2026-12-17 更新**：`--check-all` 与 `--update` 改为启动直接报错；file 源 `--end` 改为包含边界；
> checkpoint 续跑计数按本轮重新统计。
> **2026-12-23 更新**：checkpoint 续跑会重新走两层 gate 与选择策略（不再直接覆盖目标端新数据）；
> 第二层 Head 失败写入 checkpoint 续跑重试；层级 listing 记录顶层 prefix 状态；
> delimiter fallback 不再丢 `--start`；`--limit` 与 extra 删除统一原子 claim；
> `--delete-src-after` 失败按 failed 落库；scan 模式拒绝 `--files-from`/`--limit`/`--max-failure`/
> `--checkpoint-*`，CSV 写失败返回非 0；`--list-threads` 必须 ≥ 1。
> **2026-12-23 上线复审补充**：目标端 listing 中不存在的 key 也会先实时 Head，再决定复制/跳过；
> 普通同步的最终 `EndJob` 失败会返回非 0 并保留 checkpoint；损坏 checkpoint 缺少配置时安全重置，
> `--storage-class` 变化会使旧 checkpoint 失效；分片 listing 任一后端失败不再被当成部分成功。
> **2026-12-24 计数修复**：`--check-all` 的 `checked/checkedBytes` 改为按唯一对象累计（复制后复验不重复计数）；
> 信号中断写 `EndJob(failed)` 时不再漏写 `failed_objects/deleted_objects`。
> **目标读者**：负责数据迁移、日常同步与审计的交付/运维/应用团队
> **关联文档**：[README](README.md)（完整参数与数据表详解）、[迁移方案与实测记录](juicefs-s3-migration-plan.md)（2026-12-15 全量测试实录）

---

## 目录

- [1. 方案摘要](#1-方案摘要)
- [2. 与上游 JuiceFS 的区别](#2-与上游-juicefs-的区别)
- [3. 核心特性与工作原理](#3-核心特性与工作原理)
  - [3.1 双层 gate：为什么第二次运行更省、也更安全](#31-双层-gate为什么第二次运行更省也更安全)
  - [3.2 MySQL 审计：每次运行、每个对象都可查](#32-mysql-审计每次运行每个对象都可查)
  - [3.3 文件名不变、内容变化时如何判定](#33-文件名不变内容变化时如何判定)
  - [3.4 其他增强能力](#34-其他增强能力)
- [4. 推荐落地方案](#4-推荐落地方案)
- [5. 审计与验收](#5-审计与验收)
- [6. 运维约束与已知边界](#6-运维约束与已知边界)
- [7. 参数与命令速查](#7-参数与命令速查)
- [8. 常见问题（FAQ）](#8-常见问题faq)
- [9. 交付验证摘要](#9-交付验证摘要)

---

## 1. 方案摘要

### 1.1 需求

客户/应用通过**指定文件目录**，把文件系统内的文件持续同步到**指定 S3**：

1. **文件名不变**：源端相对路径与对象 key 一一对应；
2. **内容可能变化**：同名文件的内容会更新，需要识别并同步变化；
3. **可追溯**：每次同步了哪些文件、哪些失败、哪些需要人工确认，都要能查。

### 1.2 本定制版的回答

| 需求 | 本定制版能力 | 落地方式 |
|---|---|---|
| 指定目录 → 指定 S3 | 继承 JuiceFS sync 的本地文件源、S3/S3 兼容后端、多线程与重试 | `file:///data/mydir/` → `s3://.../prefix/`，相对路径保持，不改名；Windows 本地路径也支持 |
| 文件名不变 | 默认按源目录相对路径生成目标 key；目标端加前缀即可 | 例如 `dirA/fileA01.txt` → `s3://bucket/prefix/dirA/fileA01.txt` |
| 内容会变化 | **两层 gate** 自动识别变化；`--check-new` 校验新传对象；`--check-all` 定期全量校验；`--check-change` 校验传输中源变化 | 日常 `--db` 自动启用 gate；无需 `--update` |
| 每次同步可追溯 | **`--db` MySQL 审计**：每次运行一条 job + 每对象一条明细；另有跨运行的 gate 表 | `--db` + `--db-record-status copied,skipped,failed`；SQL 查询见第 5 节 |
| 失败/人工确认可发现 | `failed`、`lost`、`src_updated`、`dst_missing` 都会让 job 记 `failed`、**退出码非 0** | 退出码适合接入 cron/nohup/编排系统 |
| 断点续传 | `--enable-checkpoint`（可选 `--checkpoint-file DIR` 存本地） | 中断/失败后原命令重跑即可；未解决告警跨续跑保留 |

**推荐配置组合**：

```text
--gate=on --db <MySQL DSN> --db-record-status copied,skipped,failed --check-new [--enable-checkpoint] --no-https
```

> **不要加 `--update`**：开启 `--db`（gate 生效）后，同 key 的复制/跳过完全由两层 gate 决定，
> `--update` 不参与决策。它的旧含义只适用于无 gate 的普通分支（见 3.3 / 6.1）。

### 1.3 一句话结论

- **日常增量**：未变对象不发目标端 Head，只做两端 listing + 批量查 gate；变化的才 Head/上传/回读。
- **内容变化**：mtime 变了（新/旧）→ 第二层实时 Head 裁决；mtime 没变但 size 变了 → `src_updated` 告警不覆盖；
  mtime+size 都没变 → 仍可能漏，用 **`--check-all`（与 `--update` 互斥，启动报错）** 定期兜底。
- **可追溯**：`--db` 写 job + 每对象明细，gate 表保存每个 key 的上次成功基线；`--scan` 可做零 Head 对比审计。

---

## 2. 与上游 JuiceFS 的区别

### 2.1 定位

- **上游 JuiceFS** 是完整的分布式文件系统，提供 `format` / `mount` / `gateway` / `fsck` 等一整套命令与文件系统能力。
- **本仓库是 JuiceFS 的 sync-only fork**：只保留 `juicefs sync` 一个命令，不包含挂载、格式化、网关等；
  在此基础上针对“目录 → S3 的持续迁移 + 审计”做了大量增强。
- 继承的同步基础能力仍然保留：40 种对象存储后端、多线程、过滤/大小/时间筛选、
  `--check-all` / `--check-new` / `--check-change`、checkpoint、`--preserve-meta`、链接/加密/带宽限制等。
- 上游完整产品文档见 <https://juicefs.com/docs/zh/community/introduction>；本定制版以本仓库 README 和本文为准。

### 2.2 能力对比

| 能力 | 上游 JuiceFS | 本定制版 |
|---|---|---|
| 命令形态 | 完整文件系统（mount/format/gateway 等） | **sync-only**：只有 `juicefs sync` |
| 结果审计 | 日志/Prometheus | **`--db` MySQL 审计**：job 行 + 每对象明细表；`--db-record-status` 过滤；scan 独立库 |
| 同 key 增量决策 | 默认 size；`--update` mtime；`--check-all` 校验 | **两层 gate**（`--gate auto/on/off`）：DB 快速门卫 + 目标端实时 Head；`src_updated` / `dst_missing` / 分叉告警 |
| 目标端被应用改写的保护 | 依赖 `--update` mtime 比较 | 第二层实时 Head 总是以 `dst.mtime >= src.mtime` 保护目标端；**不需要 `--update`** |
| 同大小 + 保留 mtime 变更 | 仅 `--check-all` 才能发现 | 仍主要靠 `--check-all`；但 **`--check-all` 自动关闭本轮 gate**，带 `--db` 也能真正校验 |
| 对比扫描 | 无 | **`--scan`**：双 List 归并对比、零 Head；**`--scan-single`**：单桶盘点；`--output` CSV、`--full-key`、mtime 列 |
| 平铺迁移 | 无 | **`--flatten`**：按 basename 平铺到目标根目录；支持 `--check-change` |
| checkpoint | 基础断点续传 | 增加 **`--checkpoint-file`**、未解决告警集合 `unresolved_keys`、配置校验补齐、`--dry` 不触碰断点、files-from 精确 key 续跑 |
| `--files-from` | 基础按行读取 | 精确 key 不展开；目录前缀支持；Head/复制/Scanner 错误计入失败或直接失败；缺失 key 忽略 |
| 元数据/兼容性 | `--preserve-meta` | 另有 **`--transform-meta`**（ECS 元数据改写）、**`--style`**（S3 寻址风格）、加密包装保留元数据 |
| 收尾可靠性 | 按基础实现收尾 | SIGINT/SIGTERM 收尾、gate buffer/异步 DB 刷新、丢弃明细会让 job failed、lost 对象落库、旧 MySQL 兼容表结构等 |
| 旧参数 | `--delete-src`、`--perms` 等 | **已移除**，传入即 `flag provided but not defined`；详见 2.4 |

### 2.3 本定制版的主要增强

1. **MySQL 可追溯审计**
   - `--db`：`sync_jobs.sync_jobs`（每次运行一行）+ `juicefs_sync.objects_<job_id>`（每个对象一行）；
   - `--db-record-status`：控制明细记录哪些状态；`src_updated`/`dst_missing` 始终强制落库；
   - `--scan` / `--scan-single` 使用独立库（`scan_jobs`/`scan_sync`、`single_scan_jobs`/`single_scan`）；
   - 异步写入失败、`lost` 对象、失败退出码都有明确处理。
2. **两层 gate 增量门卫**
   - 第一层：只查 MySQL gate 表（mtime + size），大多数未变对象直接跳过，**零目标端 Head**；
   - 第二层：只对第一层放行、且目标端已有同 key 的对象实时 `Head`，保护目标端被应用改写的新数据；
   - 持续告警状态：`src_updated`、`dst_missing`、第二层跳过且大小分叉（`diff=1`）；
   - gate 表跨运行复用（表名只由 src/dst 决定），程序自动建库建表；`--gate auto/on/off` 三态控制。
3. **`--scan` 零 Head 对比 / `--scan-single` 单桶盘点**
   - 双 List 归并，输出 `matches/differs/missing/extra`（或单桶清单）；
   - `--output` 导出 CSV；`--full-key` 保留完整 key；
   - mtime 列：`--scan` 写 `source_mtime`/`target_mtime`（missing 行 `target_mtime` 为 NULL、
     extra 行 `source_mtime` 为 NULL）；`--scan-single` 只有 `source_mtime`（没有 `target_mtime` 列）；
   - 「零 Head」指不逐对象 Head：显式给 `--start` 时会额外 Head 一次起点 key
     （`--scan` 源/目各一次，`--scan-single` 一次）；
   - CSV 写失败（磁盘满等）现在会让运行失败并返回非 0，不会留下截断文件却 exit 0。
4. **`--flatten` 按文件名平铺**
   - 适合“目标桶根目录直接按文件名放”的迁移；同名冲突/Head 失败记 failed 不覆盖；
   - 支持 `--check-change`、`--bwlimit`、`--limit`/`--max-failure`。
5. **checkpoint / files-from 加固**
   - 未解决的 `src_updated`/`dst_missing` key 写入 checkpoint，续跑时显式重判；
   - 续跑恢复的 pending/failed 对象会重新 Head 源与目标端并重走两层 gate 与
     `--ignore-existing`/`--update` 判定（不会拿上一轮的 listing 快照直接覆盖目标端）；
   - 第二层 Head 失败的对象会写入 checkpoint 的 failed 集合，续跑一定重试；
   - 层级 listing（`--list-threads > 1`）会记录顶层 prefix 状态，续跑不会漏掉未列出的前缀；
   - `--check-all` 的 `markChecksum` 标记在 checkpoint 里单独保存（`size_marker`），
     续跑仍做内容校验；旧 checkpoint（只有负 size）会 failed 而不是伪判一致。
   - `--dry` 不读取/写入/删除 checkpoint；
   - 配置哈希/校验覆盖 metadata、inplace、delete-src-after、`--files-from` 内容摘要等；
   - `--files-from` 精确 key 续跑只处理该 key，目录前缀按 prefix 处理。
6. **元数据与兼容性**
   - `--preserve-meta` 保留 Content-Type 与用户元数据；`--transform-meta` 支持 ECS 元数据版本字段改写；
   - `--style path|virtual-host` 适配不同 S3 兼容实现；
   - 加密存储下继续保留 metadata；
   - 老 MySQL 兼容的 gate 表结构（`key_hash` 唯一索引、`TEXT` key 等）。
7. **收尾与可观测性**
   - S3→DB 失败、gate buffer 丢弃、异步 DB 丢弃、lost 对象、信号中断都会反映到 job/退出码；
   - `--metrics` 暴露 `juicefs_sync_*` 指标；
   - `--db` 与 `--worker`/`--manager` 互斥，避免多进程产生互相矛盾的 job。

### 2.4 兼容性变更：已移除/不再支持

以下参数在本定制版中**不存在**，直接传入会 `flag provided but not defined`：

| 参数 | 说明 |
|---|---|
| `--delete-src` | 上游旧参数；会与复制/跳过逻辑产生矛盾，已删除。保留 `--delete-src-after` |
| `--perms` | 上游旧参数；会绕过内容复制，已删除；权限保留不在本方案范围 |
| `--double-check` | 早期定制版参数；存在覆盖目标端新数据等缺陷，已删除 |
| `--fix-meta` | 早期定制版参数；已删除 |
| `--gate-table` | 早期定制版参数；gate 表名固定由 src/dst 决定，不可指定 |
| `--retry-failed` | 早期定制版参数；已删除，失败对象由下次同步重试 |

另外以下组合会被明确拒绝（启动即 FATAL）：

- `--check-all` + `--gate=on`（`--check-all` 会自动关闭 gate，二者冲突）；
- `--check-all` + `--update`（`--update` 会在校验前跳过目标端更新的对象，导致漏检）；
- `--db` + `--worker` / `--manager`（DB 审计/gate 按进程产生，不能跨 worker 汇总）；
- `--dry` + `--db`（dry-run 不写 DB）；
- `--flatten` 与删除/校验/scan/worker/断点/范围类参数互斥（详见 README 参数表）；
- `--scan` / `--scan-single` 与 `--files-from` / `--limit` / `--max-failure` / `--checkpoint-*`
  （scan 模式只做 List 归并，这些参数不会生效）；
- `--list-threads` < 1（0 会永久阻塞、负数 panic）；`--enable-checkpoint` 时
  `--checkpoint-interval` <= 0。

---

## 3. 核心特性与工作原理

### 3.1 双层 gate：为什么第二次运行更省、也更安全

首次全量迁移后，每次增量都要回答：**N 个对象里，哪些还需要重新复制？**
如果每次都对每个对象发目标端 `Head`，大桶就是每轮 N 次 API；只用旧 DB 记录又有“目标端已被应用改写”的风险。
因此把判断分成两层：

- **第一层（DB 快速门卫）**：从 MySQL gate 表读“上次成功同步时的源端 mtime/size 基线”，与本次源端 listing 比较；**不发目标端请求**；
- **第二层（实时门卫）**：只有第一层放行的少数可疑对象，才向目标端发一次 `Head` 拿实时 mtime，决定复制还是保护性跳过。

```mermaid
flowchart TD
    START["源端 listing<br/>N 个对象"] --> Q1{"第一层：源端变了吗？<br/>拿 gate 记录比对<br/>当前 listing 的 mtime + size"}
    Q1 -- "mtime 与 size 都没变<br/>（绝大多数对象）" --> SKIP["跳过<br/>零额外目标端 API 调用"]
    Q1 -- "mtime 或 size 变了<br/>记录缺失 / 上次失败" --> Q2{"第二层：目标端现在什么样，<br/>能覆盖吗？<br/>发一次 Head 拿实时 mtime"}
    Q1 -- "mtime 没变但 size 变了" --> SU["不复制<br/>记 src_updated + 告警 +<br/>退出码非 0"]
    Q2 -- "目标端不存在" --> COPY["复制"]
    Q2 -- "dst.mtime &lt; src.mtime" --> COPY
    Q2 -- "dst.mtime &gt;= src.mtime" --> PROTECT["跳过<br/>保护目标端被应用改写的新数据"]

    style SKIP fill:#d4edda
    style PROTECT fill:#fff3cd
    style SU fill:#f8d7da
```

> **图注（按当前版本代码的必要补充）**
> 1. 左支的“mtime 与 size 都没变”仅适用于 `status=success`。若 gate 记录是未解决的
>    `status=src_updated`，即使 size 又回到旧 baseline，也仍走“不复制 + 告警”分支
>    （不发第二层 Head、不复制、退出码非 0；见 3.3 / 6.1）。
> 2. 中支“mtime 变了”包含 **变新和变旧**（例如恢复旧备份）；变旧也会进入第二层 Head，
>    不再当“未变”直接跳过。记录缺失、上次 failed/skipped 同样进入第二层。
> 3. 第二层会对“第一层放行 + 非 `--force-update`”的对象实时 Head：**无论目标端 listing
>    有没有同 key**。listing 没有时也不能直接复制，因为应用可能在 listing 期间刚写入该 key；
>    Head 确认不存在才复制，`--existing` 则跳过。Head 重试后仍失败记 `failed`、**不覆盖目标端**。
> 4. **`--check-all` 不经过这张图**：它会自动关闭本轮两层 gate，走全量内容校验（见 3.3）。

**gate 状态和含义**：

| 状态 | 含义 |
|---|---|
| `success` | 上次成功同步的基线（`source_mtime` / `source_size`） |
| `src_updated` | 源端 mtime 未变但 size 变了；不复制，持续告警直到成功同步（即使 size 回到旧 baseline） |
| `skipped` | 第二层保护性跳过；`diff=1` 表示源目大小已分叉（目标端被改写） |
| `failed` | 上次失败/Head 失败；下一轮会自动重新进入第二层重试 |
| 无记录 | 第一次见到该 key；进入第二层并实时 Head（目标端 listing 无同 key 也会 Head），确认不存在才复制 |

**历史 API 实测（2026-12-15，代码 `0358fd7`，30 个对象）**：

| 历史运行 | `ListObjectsV2` | `HeadObject` | `PutObject` | `GetObject`（`--check-new`） |
|---|---:|---:|---:|---:|
| 首次全量（按 copied/checked 计数推导，未单独 trace） | — | 0 | 30 | 30 |
| 无变更增量 | 1 | **0** | 0 | 0 |
| 5 项变异（3 个需复制，其中 2 个已存在） | 1 | **2** | 3 | 3 |

**当前代码必须按下面的口径估算，不能照抄上表 Head 数**：第一层放行的对象即使不在目标端
listing，也会实时 Head。因此同一测试集在当前版本下，首次全量预计有 30 次 Head（每个源对象一次，
404 后复制），5 项变异预计有 3 次 Head（原 2 次 + 1 个新 key）；无变更增量仍为 0 次。
上述当前数字是按代码路径推导的验收预期，尚未重跑 MinIO trace。

**gate 开关**（`--gate`）：

| 值 | 行为 |
|---|---|
| `auto`（默认） | 有 `--db` 且非 scan/flatten 时自动启用；非权限类初始化失败告警降级无 gate；`--check-all` 时自动关闭本轮 gate |
| `on`（生产推荐） | 门卫是硬要求：没给 `--db`、与 scan/flatten/`--check-all` 同用、初始化失败都直接报错 |
| `off` | 不用 gate（不建 gate 表），只保留 `--db` 明细；回到普通分支（`--update` 重新生效） |

> **生产审计要求**：`auto` 在 MySQL 不可达等非权限错误下允许继续复制，本轮可能既无 gate、
> 也无 job/对象明细，最终仍可能 exit 0。要求“审计不可用就不运行”的任务必须显式使用 `--gate=on`；
> 定期 `--check-all` 与它互斥，应单独按 4.4 执行。

> gate 表名 = `sync_records_v2_<md5(src|dst)[:8]>`，只由源/目标 URL 决定，程序自动建库建表。
> 权限不足（MySQL 1044/1142）一律致命；无建库权限但库已存在且可访问会 WARNING 后继续。
> 同一个 src/dst 的多次运行共享同一张 gate 表。

### 3.2 MySQL 审计：每次运行、每个对象都可查

`--db` 写入 **job 级**与**对象级**两类记录，并由 gate 表保存跨运行基线：

| 库 | 表 | 粒度 | 说明 |
|---|---|---|---|
| `sync_jobs` | `sync_jobs` | 每次运行一行 | job id、src/dst、起止时间、对象/字节计数、状态（running/completed/failed） |
| `juicefs_sync` | `objects_<job_id>` | 每个对象一行 | source_key、target_key、size、status、error_msg、起止时间 |
| `juicefs_gate` | `sync_records_v2_<hash>` | 每个 key 一行（UPSERT） | 上次成功基线 source_mtime/source_size、状态、diff、error_msg |

- 一次同步运行**每次新建一张明细表**，表名 `objects_<job_id>`；每次运行对应一行 `sync_jobs.sync_jobs`。
- `--db-record-status` 控制正常同步的明细白名单（默认 `copied,failed`；推荐 `copied,skipped,failed`）。
  `src_updated`、`dst_missing` **始终绕过白名单**落库——它们正是最需要人工关注的。
- `--scan` 用独立 `scan_jobs` + `scan_sync`；`--scan-single` 用 `single_scan_jobs` + `single_scan`；
  `--flatten --db` 复用正常同步的 job/明细表。
- 正常同步明细的 `source_mtime`/`target_mtime` 为 NULL（mtime 基线看 gate 表）；
  `--scan` 会填充这两列（missing/extra 行只有一侧有值），`--scan-single` 只有 `source_mtime`。
- job 状态：存在 `failed`/`lost`/`dst_missing`/`src_updated` 或 DB 明细丢弃时为 `failed`，**退出码非 0**。

常用查询（把 `<job_id>` / `<hash>` 替换为实际值）：

```sql
-- 最近几次运行汇总
SELECT id, start_time, end_time, status, total_objects, copied_objects,
       skipped_objects, failed_objects, deleted_objects, total_bytes
FROM sync_jobs.sync_jobs ORDER BY start_time DESC LIMIT 10;

-- 某次运行成功复制的对象（明细表名 = objects_<job_id>）
SELECT source_key, target_key, size, status, error_msg
FROM juicefs_sync.objects_<job_id> WHERE status = 'copied';

-- 某次运行失败的对象与原因
SELECT source_key, error_msg FROM juicefs_sync.objects_<job_id> WHERE status = 'failed';

-- 当前仍待人工确认的 src_updated
SELECT `key`, source_size, source_mtime, error_msg, updated_at
FROM juicefs_gate.sync_records_v2_<hash> WHERE status = 'src_updated';

-- 第二层保护跳过且源目大小分叉
SELECT `key`, source_size, target_size, updated_at
FROM juicefs_gate.sync_records_v2_<hash> WHERE status = 'skipped' AND diff = 1;

-- 目标端被外部删除、未自动补复制
SELECT source_key, error_msg FROM juicefs_sync.objects_<job_id> WHERE status = 'dst_missing';
```

### 3.3 文件名不变、内容变化时如何判定

**路径映射**：默认按源目录相对路径生成目标 key，保留目录结构与文件名（例如源
`/data/mydir/dirA/fileA01.txt` → 目标 `s3://bucket/prefix/dirA/fileA01.txt`）。
`--flatten` 是可选的特殊模式（按 basename 平铺，不保留目录层级），日常迁移不需要。

| 源端情况 | gate 开启时（默认，`--db`） | 无 gate（无 `--db` / `--gate=off`） |
|---|---|---|
| 源端新增对象 | 目标 listing 无同 key → 仍实时 Head；确认不存在才复制（`--existing` 则跳过），成功后写 gate `success` | 默认/`--update` 都复制 |
| 源 mtime 变新（如正常编辑） | 第一层放行 → 第二层实时 Head：`dst.mtime < src.mtime` 复制；否则保护性跳过 | 默认按 size；`--update` 按 mtime（源更新才复制） |
| 源 mtime 变旧（恢复旧备份等） | **进入第二层 Head**；`dst.mtime >= src.mtime` 时跳过，gate 记 `skipped` | `--update` 下通常跳过；默认看 size |
| mtime 没变、size 变了（保留 mtime 的覆盖） | **`GateSrcUpdated`**：不复制、告警、退出码非 0、gate `src_updated`；size 回旧 baseline 仍持续告警 | 默认可能按 size 复制（覆盖目标端风险）；`--update` 可能跳过 |
| mtime、size 都没变但内容变了（同长度原地改写） | **`GateSkip` 盲区，不会触发 Head/复制**；需定期 `--check-all` 兜底 | 默认按 size 可能跳过；`--update` 也跳过；`--check-all` 兜底 |
| 目标端对象被外部删除 | 第一层 GateSkip 时用目标 listing 发现 key 缺失 → 记 `dst_missing`、不自动补、退出码非 0 | 默认按目标端不存在重新复制（会复活） |
| 源端删除 | 不清目标端；记 `extra`（`--delete-dst` 才删） | 同上 |

**校验类参数区别**：

| 参数 | 作用 | 注意 |
|---|---|---|
| `--check-new` | 本次新上传的对象传后回读 CRC32 校验 | 建议常开；只对本次复制对象生效 |
| `--check-all` | 全部对象内容校验，发现同大小同 mtime 差异并重传 | **自动关闭本轮 gate**；**与 `--update` 互斥（启动报错）**（旧版 dst 更新会先被跳过，实测 2 个差异全漏） |
| `--check-change` | 复制后确认源对象在传输期间没变；`--flatten` 也支持 | 传输中源被 touch/改写会记 failed |
| `--force-update` | 无条件复制并覆盖目标端 | 代价最大，可能覆盖应用新数据；只对确认的清单使用 |

> **为什么 `--update` 在 gate 下无关？** gate 生效时，同 key 决策完全由两层 gate 处理；
> 第二层本身就按 `dst.mtime >= src.mtime` 跳过、保护目标端新数据。`--update` 只在无 gate 的普通分支有效：
> 目标端存在时 `src.mtime > dst.mtime` 才复制，相等/更旧跳过（**不是“内容变化就复制”**）。
> 详见 [6.1](#61-mtime-与-update-参数的边界)。

### 3.4 其他增强能力

- **`--scan`**：双 List 归并，零 Head，输出 `matches/differs/missing/extra`；适合迁移验收、双方对账；
  默认跳过目录条目（不再把目录当 missing）；`--output result.csv` 可导出。
- **`--scan-single`**：只 List 源桶，记录 key/size/storage_class；`--full-key` 可保留完整 key。
- **`--flatten`**：按 basename 平铺到目标根目录（目标端逐对象 Head 判重）；同名冲突/Head 失败记 failed；
  支持 `--check-change`/`--bwlimit`/`--limit`；`--links`/`--inplace` 在该模式下忽略。
- **`--files-from`**：支持精确 key 与 `dir/` 目录前缀；不存在 key 忽略；单个 key Head/复制错误计入 `failed`；
  Scanner 读取错误（如超长行）直接失败；checkpoint 续跑精确 key 不展开前缀。
- **checkpoint**：`--enable-checkpoint` 断点续传；`--checkpoint-file DIR` 可存本地；
  未解决 `src_updated`/`dst_missing` 记入 `unresolved_keys` 跨续跑重判；
  `--dry` 不读取/写入/删除 checkpoint；配置或 `--files-from` 内容变化会换 checkpoint；
  `--storage-class` 也纳入配置哈希和兼容性校验，旧/损坏 checkpoint 缺少配置时安全重置，不会空指针崩溃。
- **信号/收尾**：SIGINT/SIGTERM 只要持有 checkpoint/DB/gate/CSV 任一种状态都会 flush 并 EndJob(failed)，
  退出码 128+signal；无 checkpoint 的 `--db` 运行也会正确结束 job（实测 SIGTERM→143、job failed、end_time 有值）。
  普通同步/worker 的最终 `EndJob` 失败会返回非 0；普通同步还会保留 checkpoint，避免审计收尾失败被当成成功。
- **失败处理**：异步明细写入丢弃会让 job failed；`lost` 对象（已扫描未处理）会落库；FATAL 退出 job 记 failed/end_time；
  `--db`/`--worker`/`--manager` 互斥；`--check-all`/`--gate=on` 互斥。

---

## 4. 推荐落地方案

### 4.1 部署前置条件

| 项 | 要求 |
|---|---|
| 运行机 | 可访问源目录与 S3 的主机；Windows 本机（NTFS 源）或 Linux/macOS 均可 |
| 源 | 本地目录路径（Windows 本地路径直接写；也可 `file:///...`）；建议应用写完关闭文件句柄 |
| 目标 | S3 或兼容对象存储；建议同 region/内网；自建端点要加 `--no-https` |
| S3 权限 | `ListBucket`、`PutObject`、`GetObject`（校验回读需要） |
| MySQL | 建议 5.7+ / 8.0 / TDSQL 等 MySQL 兼容；账号需可建库建表（或由 DBA 预建 `sync_jobs`、`juicefs_sync`、`juicefs_gate`）；**DSN 里的库名不起作用** |
| 运行形态 | **`--db` 必须是单进程模式**；不要与 `--worker`/`--manager` 同用 |
| 检查点 | 大迁移建议 `--enable-checkpoint`；单机可配 `--checkpoint-file DIR` 存本地 |

**Windows 构建**：`GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -tags nogspt -o juicefs.exe .`
（`-tags nogspt` 必需；`sync` 不需要 WinFsp，不要和上游 mount 文档混淆）。
Windows 路径用 `C:/data/mydir/` 或 `C:\data\mydir\` 均可（S3 DST 同样注意尾斜杠一致）。
详细 NTFS mtime 前提见 [6.2](#62-windows-ntfs-与-mtime)。

### 4.2 首次全量迁移

```bash
./juicefs sync \
  --gate=on -p 50 --check-new --enable-checkpoint \
  --db "mysql://syncuser:syncpass@dbhost:3306/sync_jobs" \
  --db-record-status copied,skipped,failed \
  --no-https \
  /data/mydir/ s3://mybucket/prefix/
```

注意事项（当前行为已对照代码复审；历史实测范围见第 9 节）：

- **flags 必须全部放在 SRC/DST 两个位置参数之前**；SRC 与 DST 尾斜杠必须一致；
  自建端点（MinIO/Ceph 等）必须 `--no-https`，否则会报 `http: server gave HTTP response to HTTPS client`；
- **不要加 `--update`**；
- 首次全量所有对象通常都没有 gate 基线；当前版本会先对每个源对象 Head 目标端（即使目标 listing
  没有该 key），确认不存在后复制；`--check-new` 再对每个上传对象回读校验；
- 失败/中断后原命令重跑即可（checkpoint 续传）；想推倒重来用 `--checkpoint-force-reset`；
- 不存在的源目录/空目录：按实际 listing 结果，同步仍可完成；注意尾斜杠决定 key 空间。

### 4.3 日常增量同步

```bash
./juicefs sync \
  --gate=on -p 20 --check-new \
  --db "mysql://syncuser:syncpass@dbhost:3306/sync_jobs" \
  --db-record-status copied,skipped,failed \
  --no-https \
  /data/mydir/ s3://mybucket/prefix/
```

- 不开 `--update`；gate 生效后未变对象零目标端 Head（见 3.1 实测）。
- 每次运行都全量列举两端（源目录遍历 + 目标 ListObjects）；省掉的是**未变对象的逐对象 Head**，不是 listing。
- 建议用脚本按次切分日志，配合 `flock` 防重入（示例完整脚本见 [迁移方案 §4.3](juicefs-s3-migration-plan.md)）。
- 退出码非 0 时先查 job 状态与明细中 `failed`/`lost`/`src_updated`/`dst_missing` 对象。

### 4.4 定期全量内容校验（兜底盲区）

```bash
# 推荐带 --db 留明细；--check-all 自动关闭本轮 gate（不写 gate 表）；不要同时加 --update（启动报错）
./juicefs sync --db "mysql://syncuser:syncpass@dbhost:3306/sync_jobs" \
  --db-record-status copied,skipped,failed --check-all -p 20 --no-https \
  /data/mydir/ s3://mybucket/prefix/

# 也可不带 --db
./juicefs sync --check-all -p 20 --no-https /data/mydir/ s3://mybucket/prefix/
```

- 适合抓“同大小且 mtime 未变”的原地改写；会逐对象读两端比对并重传差异。
- **不能加 `--update`**（启动报错）：修复前实测 `--check-all --update` 时目标端更新对象会先被普通分支跳过，`checked: 0`，差异全漏。
- 与 `--gate=on` 互斥（启动报错）；与 `--db` 可共存（只写明细，不写 gate）。
- `--force-update` 可全量覆盖，但代价最大，且会覆盖目标端应用新写入的数据。

### 4.5 处理 `src_updated` / `dst_missing`

`src_updated` 表示“上次成功后源被保留 mtime 地改过 size，但没复制”；不要直接全量覆盖。
先人工确认目标端是旧副本，然后只补清单：

```bash
# 1. 查 gate 表（把 <hash> 换成实际表名）
mysql -h dbhost -u syncuser -p -N -e \
  "SELECT \`key\` FROM juicefs_gate.sync_records_v2_<hash> WHERE status='src_updated'" > resync.txt

# 2. 只补这些 key（必须带同一 --db；成功复制后 RecordSuccess 才会清 gate 告警）
./juicefs sync --gate=on --files-from resync.txt --force-update --no-https \
  --db "mysql://syncuser:syncpass@dbhost:3306/sync_jobs" \
  --db-record-status copied,skipped,failed \
  /data/mydir/ s3://mybucket/prefix/
```

- **`--db` 不能省**：不带 DB 的强制补复制只会改目标端，不会写 gate `success`，下一轮仍会告警。
- 启用 checkpoint 时，未解决 key 会跨续跑继续告警（`unresolved_keys`）；**即使源 size 回到旧 baseline 也不会自动清除**。
- `dst_missing`（目标端被外部删除）同理：不自动补；确认后用清单 + `--force-update` 补回。
- 若源端内容确实已恢复且不需要覆盖，也要通过成功同步/强制补或运维确认来清除 `src_updated`；
  **普通增量再跑不会自动消除**。

### 4.6 checkpoint 与试运行

- 首次/大迁移：`--enable-checkpoint`；本地放断点：`--checkpoint-file /data/jfs-checkpoint`。
- 中断/失败：原命令重跑，自动 load/续跑；看到 `Checkpoint has N unresolved object(s) to re-check` 表示上次的
  `src_updated`/`dst_missing` 也被记着并重判。
- 试运行：`--dry`（**不能与 `--db` 同用**）；`--dry --enable-checkpoint` 会忽略旧断点、**不读取/写入/删除**已有 checkpoint。
- 改过配置/文件清单 flag（如 `--check-all`、`--check-new`、`--storage-class`、`--files-from` 内容等）会换 checkpoint 文件名，
  旧文件可能残留目标桶并计为 `extra`；`--storage-class` 变化也会使旧 checkpoint 配置校验失败。
  旧/损坏 checkpoint 若没有配置快照，会安全地从头开始，不会 panic；定期检查桶根 `.juicefs-sync-checkpoint.*.json`。

### 4.7 对账/盘点

```bash
# 双端对比（零 Head）：matches/differs/missing/extra
./juicefs sync --scan --db "mysql://syncuser:syncpass@dbhost:3306/sync_jobs" \
  --no-https /data/mydir/ s3://mybucket/prefix/

# 单桶盘点（只 List 源）并导出 CSV
./juicefs sync --scan-single --output inventory.csv --no-https /data/mydir/
```

- scan 与 scan-single 使用独立数据库：`scan_jobs`/`scan_sync`、`single_scan_jobs`/`single_scan`。
- 目录条目默认跳过（`--dirs` 时才记录），不会误报成 missing；已修复验证。
- `--full-key` 用于 `--scan-single` 记录包含 URL 前缀的完整 key。

---

## 5. 审计与验收

### 5.1 一次同步的“可追溯”闭环

1. **同步前**：gate 表 + checkpoint 决定哪些需要处理；
2. **同步中**：`sync_jobs` 一行记录 job（running → completed/failed，计数每 10 秒更新）；
   每个对象结果写入 `objects_<job_id>`；
3. **同步后**：gate 表更新成功基线 / `src_updated` / `skipped` 等；
   日志含 `Found/Copied/Skipped/Failed/Extra/Checked` 汇总与 `Gate records: N saved, M dropped`；
4. **可查**：用 SQL 查任务、明细、失败原因、待确认 key；用 `--scan` 做独立对比；
5. **可自动化**：退出码非 0 表示 `failed`/`lost`/`dst_missing`/`src_updated`/DB 丢弃/信号；便于 cron/编排报警。

**常见状态**：

| 表 | 状态 | 含义 |
|---|---|---|
| `sync_jobs.sync_jobs` | `running` / `completed` / `failed` | 运行中 / 正常结束 / 有失败、lost 或待确认对象 |
| `objects_<job_id>` | `copied` / `skipped` / `failed` / `deleted` | 本次对象处理结果 |
| | `src_updated` | 源端未复制、需人工确认（绕过白名单落库） |
| | `dst_missing` | 目标端被删、未自动补（绕过白名单落库） |
| | `lost` | 已扫描但结束时未处理（如被中止） |
| | `missing` / `differs` / `matches` / `extra` | `--scan` 结果 |
| `sync_records_v2_*` | `success` / `failed` / `skipped` / `src_updated` | gate 跨运行状态；`diff=1` 表示 skip 时源目大小分叉 |

**计数口径不要混用**：

- `Found`／`total_objects` = 本轮纳入处理范围的源对象 + 已看到的 `extra`，不是纯源端对象数；
  会受过滤、`--limit` 和 checkpoint 续跑范围影响，续跑只统计本轮实际处理量。
- `skipped` 包含 `src_updated`／`dst_missing` 的跳过项；`failed_objects` 只统计失败对象，不含 lost、`src_updated`、`dst_missing`。
  所以验收要看 job `status` 和日志中的分类计数，不能把各列简单相加。
- `checked` 现在按唯一对象累计；`--check-all` 复制后仍复验，但不重复增加 `checked/checkedBytes`。
- 信号 job 会写入 failed/deleted 计数，但只是 worker 停止前的时点快照且不含 lost 明细；中断后的最终验收应重跑并看新 job。
- 默认明细白名单不含 skipped/deleted，且 extra 不进普通明细；要按明细表对账，显式配置
  `--db-record-status copied,skipped,failed,deleted`，并单独核对 extra。
- `--scan` 复用 job 字段：`copied_objects=matches`、`skipped_objects=differs`、`deleted_objects=missing`，
  `total_objects` 不含 extra；扫描验收优先按明细 `status` 统计。

### 5.2 验收建议

交付验收可按以下最小闭环检查：

| 验收项 | 期望 |
|---|---|
| 首次全量 | 源文件数 = `copied` = 目标对象数；job completed；gate success |
| 再跑一次（无变更） | `copied: 0, skipped: N`；目标端 Head 为 0（可用 `mc admin trace` 验证）；退出码 0 |
| 修改一个已有文件（mtime 更新） | 被重传；仅该文件发生第二层 Head；`copied: 1` |
| 新增一个文件 | 新 key 先实时 Head（确认目标端不存在），再上传；成功后有 1 次 Head |
| 删除一个源文件 | 默认 `extra: 1`，目标端不删；只有 `--delete-dst` 才删 |
| 保留 mtime 但改 size | `src-updated: 1`、退出码非 0、目标端未覆盖；gate `src_updated` |
| 同大小 + 保留 mtime 改内容 | 普通增量 GateSkip；`--check-all`（与 `--update` 互斥）能发现并重传 |
| 每次运行的追溯 | `sync_jobs` 和 `objects_<job_id>` 查询能对应上本次文件清单与失败原因 |
| 中断/信号 | job 不残留 running；断点或原命令可继续 |

### 5.3 本次交付实测摘要（2026-12-15）

代码 `0358fd7`（主修复 `e9bf937`）；隔离 MySQL 26.10（13310）+ MinIO（19010）；30 个文件、122880 B。
完整命令、trace 与 SQL 结果见 [juicefs-s3-migration-plan.md 附录 A](juicefs-s3-migration-plan.md)：

- 首次全量：`Found: 30, copied: 30, checked: 30, failed: 0`，exit 0；gate 30 行 success；checkpoint 自动清理。
- 无变更增量 trace：`ListObjectsV2: 1`，**`HeadObject`/`PutObject`/`GetObject` 全 0**；`skipped: 30`。
- 5 项变异：`copied: 3, skipped: 27, extra: 1`；trace `HeadObject: 2, PutObject: 3, GetObject: 3`（仅 changed-existing 2 次 Head）。
- `src_updated`：size 改 5000 保持 mtime → exit 1 不复制；改回 4096 保持 mtime → **仍 exit 1、仍不复制**；
  带同一个 `--db` 成功补同步后恢复 success（不带 DB 只复制目标端，无法清 gate 告警）。
- 源 mtime 变旧：仅 1 次 Head（该对象），第二层跳过，gate 变 `skipped`。
- `--check-all --db`：抓出 2 个同大小同 mtime 差异并重传；gate 表未写；`--gate=on --check-all` FATAL；修复前 `--check-all --update` 实测 0 个 checked（2 个差异全漏；现在该组合启动直接报错）。
- checkpoint unresolved：跨续跑持续重判；`--dry` 前后 checkpoint sha256 一致；`--files-from` 精确 key 续跑只同步 a，不展开 ab/abc。
- SIGTERM（无 checkpoint，带 `--db`）：exit 143，job failed、end_time 有值。
- `--flatten --check-change`：传输中 touch 源 → failed（`changed during sync`）。
- `--scan`/`--scan-single`：修复后不再把目录条目计为 missing（30 objects，matches 30，extra 1）。
- 单元测试：`go test ./pkg/sync/... ./cmd/... -count=1`、`go test -race ./pkg/sync/...`、`go vet` 全部通过。

---

## 6. 运维约束与已知边界

### 6.1 mtime 与 update 参数的边界

- **同一秒内改写且大小不变**：mtime 按秒截断后与旧值相同、size 没变 → 第一层 `GateSkip`，不会有 Head/复制
  （已知盲区；只能 `--check-all` 兜底，且与 `--update` 互斥）。
- **源 mtime 变旧**（旧备份恢复）→ 进入第二层 Head，`dst.mtime >= src.mtime` 会保护跳过，gate 记 `skipped`。
- **`--update`**：
  - gate 生效时**不参与**同 key 决策；加不加结果一样。日常命令不要写。
  - 无 gate（无 `--db` / `--gate=off` / 初始化降级）时，它只是 mtime 规则：目标端存在时 `src.mtime > dst.mtime`
    才复制；相等/更旧跳过；**不是内容变化检测**。
  - `--check-all` 自动关 gate 后，**与 `--update` 互斥（启动报错）**（旧版会因目标端更新对象在进入校验前被跳过）。
- **`--check-new`** 只校验本次复制的对象；**`--check-change`** 只检查复制期间源是否变化；
  **`--check-all`** 才是全量内容校验，代价高，定期做。

### 6.2 Windows NTFS 与 mtime

- 部署形态（Windows 本机、NTFS 源）完全支持；`sync` 不需要 WinFsp。构建：
  `GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -tags nogspt -o juicefs.exe .`
- **mtime 只在写句柄关闭后保证准确**：持续打开追加写的日志/数据库文件，sync 可能读到滞后 mtime。
- 文件隧道（删除/重命名后重建）**不保留 mtime**，不受影响。
- `robocopy` 等默认保留时间戳的写入在 Windows 上很常见：**size 变了但 mtime 不变会走 `src_updated`**，
  这是常态而非边缘情况；`mtime` 与 `size` 都不变则靠 `--check-all`。
- 路径：直接 `C:/data/mydir/` 或 `C:\data\mydir\`；不要用 UNC 路径；尾斜杠规则同 Linux。
- 文件独占锁/长路径/大小写不敏感/符号链接等边界详见迁移方案 7.5。

### 6.3 gate 与审计的约束

- **不自动补复制/不自动删除**：`dst_missing`、`src_updated` 只告警落库；`--delete-dst` 才删除多余对象；
  `--delete-src-after` 才在成功后删源。
- gate 表**不要删**（跨运行基线）；明细表 `objects_*` 每次新建，需定期归档清理。
- `--db` 与 `--worker`/`--manager` 互斥；多节点同步请不要带 `--db`（也就没有 gate/审计）。
- MySQL 不可达/权限不足：权限类错误致命；非权限类 `--gate auto` 降级无 gate 并告警。
  异步明细写入丢弃会让 job failed、退出码非 0。
- **`--dry` 与 `--db` 互斥**；`--dry --enable-checkpoint` 不读写删 checkpoint。
- checkpoint 文件含配置哈希：改 `--check-all`/`--check-new`/`--files-from` 内容/`--preserve-meta` 等会换文件；
  旧文件可能残留目标桶计为 `extra`；成功后自动删除；本地 `--checkpoint-file` 同样自动清理。
- `--files-from`：缺失 key 忽略；其他 Head/复制/Scanner 错误计入 failed 或直接失败；精确 key 不展开前缀。
- `--list-threads > 1` 与 `--start/--end`：自动退回单线程 listing；**file 后端 `--end` 为包含上界**
  （2026-12-17 修复，与对象存储一致；`--end dirA/fileA12.txt` 包含 `fileA12`）；`--list-threads` 的 listing 错误会让运行失败。
- `--scan`/`--scan-single` 默认跳过目录条目（与正常同步 `--dirs=false` 一致），不会把目录误报 missing。
- 旧参数 `--delete-src`/`--perms`/`--double-check`/`--fix-meta`/`--gate-table`/`--retry-failed` 已移除，旧脚本请清理。
- `sync_jobs.start_time` 仅秒精度：同一秒两次运行排序可能撞，**按 `id` 排序**取最新。

---

## 7. 参数与命令速查

### 7.1 最相关参数

| 参数 | 作用 / 说明 |
|---|---|
| `--db <DSN>` | MySQL 审计 + 默认启用两层 gate；程序自动建库建表 |
| `--db-record-status copied,skipped,failed` | 正常同步明细记录的状态（默认 `copied,failed`）；`src_updated`/`dst_missing` 始终记录 |
| `--gate auto\|on\|off` | 两层 gate 模式：默认 auto 随 `--db` 启用；`--check-all` 自动关闭；`on` 与 `--check-all` 互斥 |
| `--check-new` | 本次新传对象回读 CRC32 校验（建议常开） |
| `--check-all` | 全量内容校验；自动关闭本轮 gate；**与 `--update` 互斥（启动报错）** |
| `--check-change` | 传输后确认源未变化（flatten 也支持） |
| `--enable-checkpoint` / `--checkpoint-file DIR` | 断点续传；本地断点目录 |
| `--checkpoint-force-reset` | 丢弃旧断点从头开始 |
| `--files-from FILE` | 按清单同步 key 或目录前缀（`dir/`） |
| `--flatten` | 按 basename 平铺到目标根目录（与删除/校验/scan/worker/断点/范围/`--files-from` 互斥） |
| `--scan` / `--scan-single` / `--output` / `--full-key` | 零 Head 对比 / 单桶盘点 / CSV / 完整 key |
| `--delete-dst` | 显式删除目标端多余对象（默认不删） |
| `--delete-src-after` | 成功后删除源对象（默认不删源） |
| `--force-update` | 强制覆盖已有对象（谨慎，建议配合 `--files-from` 清单） |
| `--existing` / `--ignore-existing` | 跳过目标端不存在 / 已存在对象 |
| `--update` / `-u` | 仅无 gate 普通分支的 mtime 规则；gate 生效时无关，日常不要用 |
| `--bwlimit` | 带宽上限（Mbps）；flatten/普通同步均可用 |
| `--dry` | 试运行（不复制；不能与 `--db` 同用；checkpoint 本轮不触碰） |
| `--threads` / `--list-threads` / `--list-depth` | 并发线程 / 列表并发 / 层级列表深度 |
| `--max-failure` | 失败 N 次后中止；达到阈值会收尾并退出 |

### 7.2 命令速查

```bash
# 首次全量
./juicefs sync --gate=on -p 50 --check-new --enable-checkpoint \
  --db mysql://syncuser:syncpass@dbhost:3306/sync_jobs \
  --db-record-status copied,skipped,failed --no-https \
  /data/mydir/ s3://mybucket/prefix/

# 日常增量（gate 生效，不写 --update）
./juicefs sync --gate=on -p 20 --check-new \
  --db mysql://syncuser:syncpass@dbhost:3306/sync_jobs \
  --db-record-status copied,skipped,failed --no-https \
  /data/mydir/ s3://mybucket/prefix/

# 定期全量校验（自动关 gate；不带 --update）
./juicefs sync --db mysql://syncuser:syncpass@dbhost:3306/sync_jobs \
  --db-record-status copied,skipped,failed --check-all -p 20 --no-https \
  /data/mydir/ s3://mybucket/prefix/

# 只补 src_updated 清单
mysql -h dbhost -u syncuser -p -N -e \
  "SELECT \`key\` FROM juicefs_gate.sync_records_v2_<hash> WHERE status='src_updated'" > resync.txt
./juicefs sync --gate=on --files-from resync.txt --force-update --no-https \
  --db "mysql://syncuser:syncpass@dbhost:3306/sync_jobs" \
  --db-record-status copied,skipped,failed \
  /data/mydir/ s3://mybucket/prefix/

# 对账 / 盘点
./juicefs sync --scan --db mysql://syncuser:syncpass@dbhost:3306/sync_jobs --no-https \
  /data/mydir/ s3://mybucket/prefix/
./juicefs sync --scan-single --output inventory.csv --no-https /data/mydir/

# dry-run 预览（不写 DB；若配合 --enable-checkpoint 也不动断点）
./juicefs sync --dry --no-https /data/mydir/ s3://mybucket/prefix/
```

---

## 8. 常见问题（FAQ）

**Q1：第二次跑增量，未变对象真的不会 `Head` 吗？**
A：默认 `--db` 开启 gate 时，`status=success` 且 mtime（按秒）+ size 都没变 → 第一层 `GateSkip`，零目标端 Head。
`0358fd7` 历史实测 30 个未变对象：`ListObjectsV2` 1 次，`HeadObject` 0 次；当前代码在该快速路径上仍为 0 Head。
注意：源/目标两端的 **listing 仍然全量**；
`--check-all` 会关闭 gate 做全量校验，不属于这个场景。

**Q2：源文件内容变了会怎么处理？**
A：按 3.3 的表判断：普通编辑（mtime 变新）→ 第二层 Head 后复制；保留 mtime 但 size 变了 → `src_updated`
告警、不复制、退出码非 0；mtime 变旧 → 第二层保护跳过；mtime 和 size 都没变 → 只能靠 `--check-all` 兜底。

**Q3：`--update` 还需要吗？**
A：gate 生效时不需要，它不参与同 key 决策。它只按 mtime 判断（源比目标新才复制，相等/更旧跳过），
**不是“内容变了就复制”**；只在无 gate 的普通分支有效。`--check-all` 时也**与 `--update` 互斥（启动报错）**。

**Q4：怎么查“这次同步了哪些文件”？**
A：`--db` 下查 `sync_jobs.sync_jobs` 找 job，再查 `juicefs_sync.objects_<job_id>`；成功列表 `WHERE status='copied'`，
失败 `WHERE status='failed'`。待人工确认看 gate 表 `status='src_updated'`；目标端被删看明细 `dst_missing`。

**Q5：发现 `src_updated`，而且源 size 又变回旧值了，为什么还告警？**
A：`src_updated` 是“未解决”标记，表示自上次成功同步以来源端被改过；size 回到旧 baseline 不能证明内容等同于
上次成功的副本。必须**带同一个 `--db` 真正成功同步**（如确认后 `--gate=on --db <原连接> --files-from 清单
--force-update`）才会写回 gate `success` 并清告警；只复制目标端但不带 DB 不会闭环，普通重跑也不会自动消失。

**Q6：目标端被应用改写了/被删了会怎样？**
A：第二层实时 Head 发现 `dst.mtime >= src.mtime` → 保护性跳过（source size 不等时 gate `diff=1` 告警）；
目标端被删 → 记 `dst_missing`、不自动补、退出码非 0。两者都不会自动覆盖，需人工确认后用 `--force-update` 补。

**Q7：能多 worker/多节点一起跑吗？**
A：`--db` 与 `--worker`/`--manager` 互斥，本方案的审计和 gate 都需要单进程运行。
多节点同步不要带 `--db`（也就没有 gate/审计）。

**Q8：checkpoint 续跑会漏掉之前的 `src_updated` 告警吗？**
A：不会。未解决 key 持久化在 `unresolved_keys`，续跑先重判；实测跨 3 轮继续告警，直到补同步成功才清除。
`--files-from` 精确 key 的续跑也不会被当成 prefix 展开；`--dry` 不读取/写入/删除 checkpoint。

**Q9：旧脚本里的 `--delete-src`、`--perms` 或 `--double-check` 还能用吗？**
A：不能，均已是 unknown flag；请按 2.4 清理。删除目标端多余对象用 `--delete-dst`，删源用 `--delete-src-after`。

**Q10：Windows 可以用吗？**
A：可以，本 fork 有 Windows 路径适配与专门的构建标签（`-tags nogspt`）；部署前先小目录验证 listing/mtime/gate 落库。
本次 2026-12-15 的完整实测在 macOS 上完成；Windows 侧仍建议按迁移方案 7.5 做首次真机验收。

---

## 9. 交付验证摘要

- **历史验证时间**：2026-12-15
- **历史验证代码**：`0358fd7`（已包含主修复 `e9bf937`）；本轮代码复审基线为 HEAD `93019c9` 加上线复审修复
- **环境**：macOS arm64 + 隔离 MySQL 26.10（端口 13310）+ MinIO（端口 19010）；源 30 文件 120 KiB；
  生产部署仍按 [迁移方案 7.5](juicefs-s3-migration-plan.md) 验证 Windows 真机。
- **历史关键实测**：全量 30/30；无变更增量 0 次 Head；5 项变异仅 2 次 Head；`src_updated` 持续告警/回退不清除；
  mtime 变旧进入第二层；`--check-all` 抓 2 个隐藏差异且不改 gate；checkpoint unresolved 跨续跑有效；
  `--dry` 不改 checkpoint；信号 exit 143 且 job failed；flatten `--check-change` 生效；scan 目录误报已修复。
- **历史自动化回归**：`go test ./pkg/sync/... ./cmd/... -count=1`、`go test -race ./pkg/sync/...`、`go vet` 全部通过。
- **本轮自动化验证（2026-12-23，当前工作区）**：`go test ./pkg/sync/... ./pkg/object/... ./cmd/... -count=1`、
  `go test -race ./pkg/sync/... ./pkg/object/... -count=1`、`go vet ./pkg/sync/... ./pkg/object/... ./cmd/...`
  全部通过；macOS arm64 与 Windows amd64 的 `-tags nogspt` 构建通过。
  本轮未重跑真实 MySQL/MinIO，也未做 Windows 真机验收；当前 Head 次数仍需在生产同构环境确认。
- **2026-12-24 计数修复验证**：同一套完整单测、race、`go vet ./pkg/sync/... ./pkg/object/... ./cmd/...`
  以及 macOS/Windows `nogspt` 构建全部通过；新增 `TestCheckAllCountsCheckedObjectOnce`、
  `TestSignalJobInfoIncludesAllCounters` 均通过。
- 完整命令、日志、trace 与 SQL 核对见 **[迁移方案附录 A](juicefs-s3-migration-plan.md)**。

---

*本文与 [README](README.md) 如有细节冲突，以当前版本代码及 README 参数表为准；大规模上线前请按第 5.2 节做小目录验收。*
