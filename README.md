# JuiceFS Sync —— 对象存储同步工具

高性能、多线程的对象存储同步工具，用 Go 编写。支持 40 种存储后端，包括 S3、OSS、Azure Blob、GCS、MinIO、本地文件系统、HDFS、NFS、Ceph 等。

> 本仓库是 JuiceFS 的 **sync-only fork**：只保留 `juicefs sync` 一个命令，
> 不含 `format` / `mount` / `gateway` 等上游功能，并在上游 sync 基础上增强了：
> MySQL 结果记录（`--db`）、两层 gate 增量优化（`--gate`）、
> 断点续传（checkpoint）、`--scan` / `--scan-single` 对比扫描、
> `--flatten` 按文件名平铺等。

## 目录

- [快速开始](#快速开始)
- [前置条件](#前置条件)
- [核心概念](#核心概念)
- [常用场景](#常用场景)
- [完整参数参考](#完整参数参考)
- [MySQL 数据表详解](#mysql-数据表详解)
- [gate 权限语义与验证](#gate-权限语义与验证)
- [第二层 gate 跳过的源目分叉告警与验证](#第二层-gate-跳过的源目分叉告警与验证)
- [源端保留 mtime 覆盖的检测（src_updated）与验证](#源端保留-mtime-覆盖的检测src_updated与验证)
- [checkpoint、信号与失败控制](#checkpoint信号与失败控制)
- [使用建议](#使用建议)
- [与上游 JuiceFS 的差异](#与上游-juicefs-的差异)
- [已知限制](#已知限制)
- [编译与测试](#编译与测试)
- [开发记录](#开发记录)

## 快速开始

```bash
# 编译
make juicefs

# 全量同步（S3 → MinIO）
juicefs sync s3://mybucket s3://backup

# 增量同步（目标更新的跳过；配合 --db 走两层 gate；gate 库由程序自建）
juicefs sync --db mysql://user:pass@host:3306 s3://mybucket s3://backup

# 只对比不复制（输出 CSV）
juicefs sync --scan --output result.csv s3://mybucket s3://backup

# 单桶盘点（只 List 源桶，输出 CSV）
juicefs sync --scan-single --output inventory.csv s3://mybucket
```

## 前置条件

- **存储 URI**：`[NAME]://[ACCESS_KEY:SECRET_KEY[:TOKEN]@]BUCKET[.ENDPOINT][/PREFIX]`，
  凭证也可通过环境变量传入（如 `ACCESS_KEY` / `SECRET_KEY`，不同后端变量名见 `pkg/sync/config.go` 的 `envList()`）。
- **MySQL（可选）**：使用 `--db` 记录结果时需可连通的 MySQL；DSN 格式
  `mysql://user:pass@host:3306[/dbname]`。**DSN 里的库名对两层 gate 没有任何影响**：
  gate 表由程序自己建在专用库 `juicefs_gate` 里，用户既不需要预先建库，也不需要建表。
  DSN path 指定的库名只影响 `--db` 明细侧（明细表走硬编码的 `sync_jobs` / `juicefs_sync` 等库）。
- **gate 的权限要求**：账号至少要能「访问 `juicefs_gate` 库 + 建表 + 读写 gate 表」；
  没有建库权限也能跑（会打 WARNING），细节与 23 条端到端验证见
  [gate 权限语义与验证](#gate-权限语义与验证)。
- **`--scan` / `--scan-single` 必须搭配 `--db` 或 `--output`**，否则直接报错退出。
- **`--dry` 与 `--db` 互斥**：只要传了 `--dry` 就不能传 `--db`。dry-run 承诺「不写任何东西」，
  而 `--db` 会写两类持久化状态——两层 gate 的 gate 表（producer 侧的 `RecordSkip` 不受 worker 的
  Dry 分支保护，会把 `status=success` 改写成 `skipped`，下一轮 `firstGate` 因 `status != success`
  永久放行第二层，**第一层快速路径对这些对象不可恢复地失效**）和明细表的 job 行/对象明细。
  预览结果本来就该只出现在终端/CSV 里，所以直接禁掉这个组合（exit=1）。
- **checkpoint**：启用 `--enable-checkpoint` 后，断点以 JSON 文件形式保存；
  默认存放在**目标端**对象存储（`.juicefs-sync-checkpoint.<md5>.json`，完成后自动删除），
  单机场景可用 `--checkpoint-file DIR` 改存本地目录，避免在目标桶产生临时对象。

## 核心概念

### 迁移逻辑总览

```mermaid
flowchart TD
    A["juicefs sync SRC DST"] --> B["解析 flags + 前置校验（cmd/sync.go）<br/>scan 需 --db 或 --output<br/>flatten 与删除/校验/scan/worker/断点/范围类互斥<br/>--gate 取值必须是 auto/on/off"]
    B --> C["创建 src/dst ObjectStorage<br/>设置 concurrent / limiter / 加密包装"]
    C --> D{"模式分支<br/>Sync() 顺序：scan-single → scan → flatten → 正常同步"}

    D -- "--scan-single" --> SS["只 List 源桶（零 Head）<br/>记录 key/size/storage_class<br/>→ single_scan 库 或 CSV"]
    D -- "--scan" --> SC["src/dst 双 List 归并对比（零 Head）<br/>matches / differs / missing / extra<br/>→ scan_sync 库 或 CSV"]
    D -- "--flatten" --> FL["按 basename 平铺到目标根目录<br/>Head 驱动判重（headWithRetry）<br/>同名冲突 / Head 失败 → failed，不覆盖<br/>--dry 只打日志；copy 后 Chtimes 保留源 mtime<br/>不经过两层 gate；--db 复用正常同步的 job/明细表"]
    D -- "正常同步" --> N["正常迁移流程"]

    N --> DB{"--db ?"}
    DB -- "是" --> DB1["AsyncDbService + StartJob(running)<br/>建 sync_jobs / juicefs_sync<br/>无建库权限但库已存在且可访问 → WARNING 继续<br/>库不存在或账号无权访问 → 致命退出"]
    DB1 --> GM{"--gate ?"}
    DB -- "否" --> CK

    GM -- "off" --> CK
    GM -- "auto（默认）/ on" --> GT["初始化两层 gate<br/>库 juicefs_gate（程序自建）<br/>表 sync_records_v2_md5(src.String()|dst.String())[:8]（不可指定）<br/>建表 → schema 校验 → 写权限探测（事务内写哨兵 + ROLLBACK）"]
    GT --> GTR{"初始化结果"}
    GTR -- "成功" --> CK
    GTR -- "权限不足（无建库权限但库可用除外）" --> FATAL["致命退出<br/>--db account lacks the privileges …"]
    GTR -- "非权限类失败 + on" --> FATAL
    GTR -- "非权限类失败 + auto" --> DEG["降级为 no gate<br/>收尾打 Two-layer gate was NOT active …"]
    DEG --> CK

    CK{"--enable-checkpoint ?"}
    CK -- "是" --> CK1["CheckpointManager<br/>--checkpoint-force-reset → 删旧断点重来<br/>否则 Load + ValidateConfig（配置哈希不符则重来）<br/>恢复 prefix 状态 / pending / failed / multipart / delay-del<br/>本轮计数从 0 重新统计"]
    CK -- "否" --> SRC
    CK1 --> SRC

    SRC{"producer 来源"}
    SRC -- "--files-from" --> PF["produceFromList<br/>按 key（或目录前缀）逐个处理"]
    SRC -- "有可恢复断点" --> PR["restoreFromCheckpoint"]
    SRC -- "默认" --> PS["startProducer<br/>按前缀并发 listAll<br/>--list-threads / --list-depth"]
    PF --> LOOP
    PR --> LOOP
    PS --> LOOP

    LOOP["produce 主循环（逐个 src 对象）"] --> F0{"是目录且未开 --dirs ?"}
    F0 -- "是" --> CONT["忽略（仅推进 checkpoint 游标）"]
    F0 -- "否" --> F1{"--limit 已用尽 ?"}
    F1 -- "是" --> RET["producer 正常返回 nil"]
    F1 -- "否" --> F2["incrTotal + trackScannedKey"]
    F2 --> AL["src/dst key 字典序双指针对齐<br/>途中 dst 多出的 key 交给 handleExtraObject"]
    AL --> EX{"handleExtraObject（dst 多出）"}
    EX -- "无 --delete-dst / 目录且未开 --dirs / limit=0" --> EXA["extra++（不删）"]
    EX -- "--delete-dst 且是目录" --> EXB["进 dstDelayDel 延迟删除队列"]
    EX -- "--delete-dst 且是文件" --> EXC["投递 markDeleteDst 任务"]
    AL --> G1

    G1{"第一层 gate 启用 ?<br/>gateSvc != nil<br/>且非 --force-update<br/>且非 --ignore-existing"}
    G1 -- "否" --> CMP
    G1 -- "是" --> G1B{"firstGate<br/>status=success/src_updated<br/>且 src.mtime 未变 ?"}
    G1B -- "是，status=success，size 未变，dst 仍存在" --> SKIP1["skipIt<br/>消费 dst 游标，零 dst Head 调用"]
    G1B -- "是，status=success，size 未变，但 dst 已不存在" --> DM["记 dst_missing<br/>（绕过 --db-record-status 白名单）<br/>不自动补复制<br/>收尾告警 + 建议 --force-update"]
    G1B -- "是，但 size 变了<br/>或 status=src_updated 且 size 未变（含回到旧 baseline）" --> SU["GateSrcUpdated：记 src_updated<br/>（gate 表 + 明细表，绕过白名单）<br/>不复制（dst 可能已被应用改写）<br/>收尾告警 + 退出码非 0"]
    G1B -- "否 / 无记录 / failed / skipped / mtime 变了" --> CMP

    CMP{"dst 同 key 存在 ?"}
    CMP -- "不存在" --> EXQ{"--existing ?"}
    EXQ -- "是" --> SKIP1
    EXQ -- "否" --> SEND
    CMP -- "存在" --> IGQ{"--ignore-existing ?"}
    IGQ -- "是" --> SKIP1
    IGQ -- "否" --> G2{"gateSvc != nil ?"}

    G2 -- "是（启用门卫）" --> GFQ{"--force-update ?"}
    GFQ -- "是" --> GACT["ActionSend"]
    GFQ -- "否" --> G2H["对目标端实时 Head<br/>headWithRetry(dst, key)（最多 3 次）"]
    G2H -- "Head 失败" --> G2E["failed++ / 写明细 failed<br/>RecordFailure → gate buffer<br/>不覆盖目标端；退出码非 0"]
    G2H -- "不存在且 --existing" --> SKIP1
    G2H -- "不存在" --> GACT
    G2H -- "存在（用 Head 返回的 mtime/size）" --> G2B{"第二层 gate<br/>实时比较 src/dst mtime"}
    G2B -- "dst.mtime >= src.mtime" --> SKIP2["ActionSkip：保护 dst 新数据<br/>RecordSkip（diff = size 不等）<br/>size 不等 → 计入分叉告警"]
    G2B -- "dst.mtime < src.mtime" --> GACT
    GACT --> SEND
    G2 -- "否（未启用门卫）" --> NG{"fork 原有比较逻辑"}
    NG -- "--force-update<br/>或 --update 且 src.mtime > dst.mtime<br/>或 非 --update 且 size 不同" --> SEND
    NG -- "--update 且 src.mtime < dst.mtime" --> SKIP1
    NG -- "--check-all" --> MKC
    NG -- "其它（size 相同 / mtime 相等）" --> SKIP1

    SEND["sendTask(obj)<br/>普通 copy"] --> TASKS
    MKC --> TASKS
    EXC --> TASKS

    TASKS["tasks 通道（缓冲 10240；manager 模式为 1）<br/>checkpoint 记录 pending key"] --> W["worker × --threads"]
    W --> WD{"任务标记"}
    WD -- "markDeleteDst" --> W2["删除 dst 对象"]
    WD -- "markChecksum" --> W4["checkSum：相等 → skipped<br/>不等 → 继续复制"]
    WD -- "普通 copy" --> W5["copyData<br/>源端 Head 走 headWithRetry(3)<br/>重试耗尽即 failed（不再静默丢元数据）"]
    W2 --> RES
    W4 --> RES
    W5 --> RES

    RES{"结果"}
    RES -- "成功" --> RS["copied++ / deleted++ / checked++<br/>RecordSuccess → gate buffer<br/>写明细（受 --db-record-status 过滤）"]
    RES -- "跳过" --> RK["skipped++"]
    RES -- "失败" --> RF["failed++<br/>RecordFailure → gate buffer<br/>checkpoint 记 failed key"]

    RF --> MF{"failed >= --max-failure ?"}
    MF -- "是" --> EXIT1["syncExitFunc() 收尾后 os.Exit(1)"]
    MF -- "否" --> FIN

    RS --> FIN
    RK --> FIN
    SKIP1 --> FIN
    SKIP2 --> FIN
    DM --> FIN
    SU --> FIN
    G2E --> FIN
    EXA --> FIN
    EXB --> FIN
    CONT --> FIN
    RET --> FIN

    PS -. "listing 失败（nil 哨兵）" .-> ABORT
    PR -. "恢复失败" .-> ABORT
    PF -. "出错" .-> ABORT
    ABORT["abortSync<br/>先 cancel listing / close(tasks) + wg.Wait()<br/>等 worker 退出后再走完整收尾<br/>job=failed、lost 落库、保留 checkpoint"] --> FIN

    FIN["收尾 syncExitFunc()"] --> E1["打印 Found: total / excluded / skipped / copied / extra<br/>checked / deleted / failed / dst-missing / src-updated / lost"]
    E1 --> E2{"lost > 0 ?"}
    E2 -- "是" --> E3["告警列出 lost key（上限 100）<br/>lost 始终落库（不受白名单限制）"]
    E2 -- "否" --> E4
    E3 --> E4{"dst_missing > 0 ?"}
    E4 -- "是" --> E5["告警 + 建议 --force-update<br/>全部对象都 dst-missing 时提示检查 SRC/DST 尾斜杠"]
    E4 -- "否" --> E6
    E5 --> E6{"分叉跳过 > 0 ?"}
    E6 -- "是" --> E7["告警全量数量 + 前 20 个样本（key, src/dst size）"]
    E6 -- "否" --> E8
    E7 --> E8{"src_updated > 0 ?"}
    E8 -- "是" --> E9["WARNING 全量数量 + 前 20 样本（key, src size then -> now）<br/>提示查 gate 表 status='src_updated'<br/>确认目标端是旧副本后用 --files-from + --force-update 补"]
    E8 -- "否" --> E10
    E9 --> E10{"第一层快速跳过 > 0 ?"}
    E10 -- "是" --> E11["INFO：N 个对象走快速路径<br/>内容一致性本次未验证<br/>（mtime+size 双一致查不出同长度原地改写）<br/>需要内容校验用 --check-all（自动关闭 gate）"]
    E10 -- "否" --> E12
    E11 --> E12["flush gate buffer → Gate records: N saved, M dropped<br/>关闭 AsyncDbService → EndJob(completed/failed)<br/>执行 delayDel（目录延迟删除）<br/>成功则删除 checkpoint"]
    E12 --> DONE["退出<br/>failed / lost / dst_missing / src_updated 任一 > 0 → job=failed 且退出码非 0"]

    N -. "--worker 列表" .-> MGR["startManager 分发任务 + launchWorker 子进程"]
    N -. "--manager addr" .-> WRK["worker 进程：从 manager 取任务"]
```

> `--gate` 的前置校验发生在建连接之前：`on` 但没给 `--db`、或与 `--scan` / `--scan-single` /
> `--flatten` 同用、或取值不是 `auto`/`on`/`off` → 直接报错退出。
> 这三种模式配 `--db` 时只写明细表（job 表 + 对象明细），**不初始化两层 gate**；
> `--flatten` 与删除/校验/scan/worker/断点/范围类参数互斥，详见参数参考。
> `--dry` 与 `--db` 互斥：dry-run 不允许写 gate 表与明细表（否则会把 gate 的 `success`
> 记录改写成 `skipped`，第一层快速路径不可恢复地失效）。
> 「无建库权限但库已存在且账号能访问」这条降级分支（明细侧与 gate 侧共用）见
> [gate 权限语义与验证](#gate-权限语义与验证)。

### 数据流

```
                 ┌──────────────┐
                 │   ListAll    │  ← 每个前缀一个 goroutine
                 └──────┬───────┘
                        │ object.Object 通道
                        ▼
             ┌──────────────────┐
             │     生产者       │  ← 比较源/目标、过滤、排序、gate 决策
             │  (produce/tasks) │
             └──────┬──────────┘
                    │ object.Object 通道（缓冲 10240）
                    ▼
        ┌───────────────────────┐
        │  工作池               │  ← config.Threads 个 goroutine
        │  copyData / checkSum  │
        │  deleteObj            │
        └───────────────────────┘
```

### 默认对比决策矩阵（未启用 gate 时）

对应 `produce()` 里 `gateSvc == nil` 的分支（`pkg/sync/sync.go`）。**启用两层 gate 后，
同 key 的决策完全由两层 gate 接管，这张表不再适用**（`--update` 也不参与）。

| 条件 | 动作 |
|------|------|
| 目标端不存在 | 复制；`--existing` 时跳过 |
| 目标端存在 + `--ignore-existing` | 跳过（不比较大小/mtime） |
| 目标端存在 + `--force-update` | 复制并覆盖 |
| 目标端存在 + `--update` 且 `src.mtime > dst.mtime` | 复制 |
| 目标端存在 + `--update` 且 `src.mtime <= dst.mtime` | 跳过（保护目标端新数据） |
| 目标端存在 + 未开 `--update` 且 size 不同 | 复制 |
| 目标端存在 + 未开 `--update` 且 size 相同 | 先看 `--check-all`：开启则校验，否则跳过 |
| 目标端多余 + `--delete-dst` | 删除文件（投递 `markDeleteDst`）；目录进 `dstDelayDel` 延迟删除队列 |
| 目标端多余 + 无 `--delete-dst` | 记 `extra`，不删 |
| 目标端多余 + `--limit` 已用尽 / 目录且未开 `--dirs` | 记 `extra`，不删 |

判定顺序上有两个容易忽略的点：

- **目标端对齐先于一切决策**：`handleExtraObject` 在双指针对齐过程中就把 dst 多出的 key 处理掉，
  所以 `--delete-dst` 删的是「源端确实没有」的对象，不会误删被 gate 跳过的对象。
- **`--ignore-existing` / `--force-update` 会关掉第一层 gate**：`useFirstGate` 要求
  `gateSvc != nil && !ForceUpdate && !IgnoreExisting`。前者因为 skip 决策完全由 dst listing 决定、
  查 DB 纯属浪费；后者因为强制覆盖时门卫无意义。
- **`--update` 只和 mtime 有关，不是“内容变了就复制”**：未启用 gate 的普通分支里
  （且未开 `--force-update` / `--ignore-existing`），目标端存在时只有
  `src.mtime > dst.mtime` 才复制；mtime 相等或更旧都跳过。size 变了但 mtime 没更新也不会复制。
  mtime 按秒比较（`Unix()`），同一秒内的更新可能判不出来。它和默认的 size 比较是二选一，
  不是叠加（开启 `--update` 后不再因为 size 不同而复制）。
- **启用两层 gate 后，`--update` 不参与同 key 决策**：复制/跳过完全由两层 gate 接管；
  第二层本来就以 `dst.mtime >= src.mtime` 跳过、保护目标端新数据，`--update` 加不加结果一样。
  `--update` 只在 gate 未生效的路径（没给 `--db`、`--gate=off`、初始化降级、
  `--check-all` 自动关闭 gate、`--flatten` 等）恢复旧语义。
- **`--check-all` 与 `--update` 互斥（启动报错）**：`--check-all` 会自动关闭 gate、回到普通分支；
  若再开 `--update`，目标端更新的对象会在进入 checksum 校验前被跳过，可能漏检。
  现在 `Sync()` 入口直接拒绝该组合并返回错误，需要全量校验时不要同时开 `--update`。

### gate 是什么，为什么分两层

第一次全量迁移之后，每次跑增量都要回答同一个问题：**这 N 个对象里，哪些需要重新复制？**

最朴素的做法是每个对象都 `Head` 一次目标端，比对 mtime / size。但几十亿对象 × 每轮全量 Head
= 每轮几十亿次 API 调用——慢，而且对象存储按请求数计费。

gate 就是为了把「每轮全量 Head」压成「只检查少数可疑对象」而引入的**账本**：MySQL 里一张表，
每个 key 一行，记下「上次成功同步时源端长什么样」（`source_mtime` / `source_size` / `status`）。

#### 为什么一层不够

关键在于两个信息源的成本和时效完全不同：

| 信息源 | 成本 | 时效 |
|--------|------|------|
| gate 表（MySQL 记录） | **便宜**：500 key/批的 IN 查询，且与 listing 并行 | **可能过期**——它只是上次运行时的快照 |
| 目标端实时状态（`Head`） | **贵**：每对象一次 API | 准确 |

- **只有第一层**：DB 说「同步过」就跳过。但迁移期间应用可能已经切到目标端并改写或删除了对象，
  DB 记录对这件事一无所知——要么漏掉保护（覆盖掉应用写进去的新数据），要么漏掉删除。
- **只有第二层**：每轮全量 Head，gate 的增量优化等于白做。

所以两层是「便宜但可能过期」+「贵但准确」的分工，各自只回答一个问题：

```mermaid
flowchart TD
    START["源端 listing<br/>N 个对象"] --> Q1{"第一层：源端变了吗？<br/>拿 gate 记录比对<br/>当前 listing 的 mtime + size"}
    Q1 -- "mtime 与 size 都没变<br/>（绝大多数对象）" --> SKIP["跳过<br/>零额外目标端 API 调用"]
    Q1 -- "mtime 或 size 变了<br/>记录缺失 / 上次失败" --> Q2{"第二层：目标端现在什么样，能覆盖吗？<br/>发一次 Head 拿实时 mtime"}
    Q1 -- "mtime 没变但 size 变了" --> SU["不复制<br/>记 src_updated + 告警 + 退出码非 0"]
    Q2 -- "目标端不存在" --> COPY["复制"]
    Q2 -- "dst.mtime &lt; src.mtime" --> COPY
    Q2 -- "dst.mtime &gt;= src.mtime" --> PROTECT["跳过<br/>保护目标端被应用改写的新数据"]

    style SKIP fill:#d4edda
    style PROTECT fill:#fff3cd
    style SU fill:#f8d7da
```

- **第一层（DB 快速门卫）** 回答「**源端变了吗？**」——只读 MySQL，**不发任何额外的目标端请求**。
  绝大多数对象在这里就被挡掉了。
- **第二层（目标端实时门卫）** 回答「**目标端现在什么样，能覆盖吗？**」——对第一层放行的
  少数对象发一次 Head。具体来说，只要通过第一层且不是 `--force-update`，就会发 `Head`，
  **无论目标端 listing 是否已列出同 key**；Head 失败会记为 `failed` 并拒绝覆盖，**不会当成目标端不存在**。

换句话说：**只有第一层放行的对象，才值得花一次 Head 去问目标端的实时状态**。

> 第一层并不是「完全不看目标端」。目标端 listing 已经在内存里和源端双指针对齐好了，
> 所以「目标端这个 key 还在不在」是**免费**的——`dst_missing` 正是靠这个零 Head 检出来的。
> 第一层只是**不额外发 Head**。
> 第二层才负责发 Head 拿实时状态：listing 可能是在大桶上跑了很久之前读到的快照，不能拿它
> 当最终覆盖依据。

#### 四种方案对比

| 方案 | 目标端 Head 调用 | 能保护目标端新数据 | 能发现目标端被删 |
|------|------------------|-------------------|-----------------|
| 不用 gate | N（全量） | ✅ | ✅ |
| 只有第一层 | 0 | ❌ DB 记录可能过期 | ✅ 靠 listing 对齐 |
| 只有第二层 | N（全量） | ✅ | ✅ |
| **两层（本工具）** | **仅第一层放行的对象** | ✅ | ✅ |

#### 一个具体场景

拿 `a.txt` 走一遍，看两层各自在什么时候起作用：

```
运行 1（全量）
  源端 a.txt   mtime=10:00  size=100
  目标端 listing 没有 a.txt → 仍实时 Head 确认目标端当前不存在 → 复制
  gate 记账：a.txt  status=success  source_mtime=10:00  source_size=100

—— 迁移完成，应用切到目标端，把 a.txt 改写了 ——
  目标端 a.txt  mtime=14:00  size=120     ← gate 记录对这件事一无所知

运行 2（增量，源端没动）
  第一层：src mtime 10:00 == 记录 10:00，size 100 == 100  → GateSkip
         零额外目标端 API；应用改写目标端这件事根本没被看到
  → 跳过。正确：源端没变，本来就不需要同步

运行 3（源端也改了）
  源端 a.txt   mtime=16:00  size=150
  第一层：mtime 变了 → 放行第二层
  第二层：Head 目标端 → dst mtime 14:00 < src 16:00 → 复制覆盖
         （若应用在 16:00 之后又改过目标端，dst mtime > src mtime → 跳过保护）

运行 3'（源端被保留 mtime 的方式覆盖：cp -p / rsync -t / touch -r）
  源端 a.txt   mtime=10:00（没变）  size=100 → 150
  第一层：mtime 没变但 size 变了 → GateSrcUpdated
         → 不复制，记 src_updated + 告警 + 退出码非 0
         （目标端可能是应用写进去的新数据，自动覆盖会毁掉它）
```

运行 2 说明了为什么第一层可以「免费」——源端没变时，压根不需要知道目标端什么样。
运行 3 说明了为什么第一层不能单独用——源端变了时，必须问目标端实时状态才敢覆盖。
运行 3' 是第一层把 size 也纳入判定后才抓得到的场景，详见
[源端保留 mtime 覆盖的检测（src_updated）与验证](#源端保留-mtime-覆盖的检测src_updated与验证)。

#### 什么时候 gate 不生效

| 情况 | 原因 |
|------|------|
| 没给 `--db` | 没有账本可查 |
| `--gate off` | 明确不用门卫（不建库不建表），只保留明细表 |
| `--force-update` | 强制以源覆盖目标，门卫无意义 |
| `--ignore-existing` | skip 决策完全由 dst listing 决定，查 DB 纯属浪费 |
| `--check-all` | 自动关闭两层 gate（`--gate=on` 直接报错）：必须逐对象进入校验，不能被 GateSkip/ActionSkip 短路 |
| `--scan` / `--scan-single` / `--flatten` | 这三种模式只写明细表，不初始化两层 gate |

### 两层 gate（增量优化）

配置 `--db`（且非 scan 模式）时自动启用。代码在 `pkg/sync/gate.go` 与 `pkg/sync/sync.go` 的 `produce()`。

**开关 `--gate`（三态）**：

| 值 | 行为 |
|----|------|
| `auto`（默认） | 随 `--db` 自动启用；**非权限类**初始化失败（如 MySQL 不可达）只告警并降级，收尾再打一条 `Two-layer gate was NOT active …` 告警 |
| `on` | 门卫是硬要求：没给 `--db`、与 `--check-all` / `--scan` / `--scan-single` / `--flatten` 同用、或初始化失败，都直接报错退出，不允许静默降级 |
| `off` | 明确不用门卫（不建库不建表），只保留 `--db` 明细表 |

**权限不足一律致命**（即使 `--gate=auto`）：门卫的库、表、记录都由程序自己建自己写，账号做不到就是配置问题，
静默降级成「没有门卫」只会让人以为门卫在工作。唯一例外是**没有建库权限但库已存在且账号能访问**——
这种情况继续运行并打 WARNING，详见 [gate 权限语义与验证](#gate-权限语义与验证)。

> **生产审计必须成功时不要依赖 `auto`**：MySQL 不可达等非权限错误可能让 `auto` 降级为无 gate、
> 无 job/对象明细但仍继续复制并 exit 0。普通首次/增量任务应显式使用 `--gate=on`，让初始化失败直接非 0。
> `--check-all` 与 `--gate=on` 互斥，只能带 `--db` 运行，需在调度脚本中核验退出码和 job 完成状态。

**第一层（DB 快速门卫）** `firstGate(obj, record, forceUpdate)`：

| DB 记录状态 | 决策 |
|------------|------|
| 记录缺失 | 进入第二层 |
| `status != success` 且 `!= src_updated`（上次失败/中断/被跳过） | 进入第二层 |
| `status == success` 且源 mtime 按秒截断后相等**且源 size 未变** | `GateSkip`，**零目标端 API 调用**（用已对齐的 dst 列表判断目标端是否还在） |
| ↳ 上一行命中、且目标端对象**仍在** | 正常跳过（消费 dst 游标） |
| ↳ 上一行命中、但目标端对象**已不存在** | 记 `dst_missing`（绕过 `--db-record-status` 白名单）+ 收尾告警，**不自动补复制**；job 记 `failed`、**退出码非 0** |
| `status == success` 但源 mtime 变新或变旧（按秒截断后不相等） | 进入第二层 |
| **源 mtime 未变但源 size 变了** | `GateSrcUpdated`：记 `src_updated`（gate 表 + 明细表）+ 收尾告警，**不复制**；job 记 `failed`、**退出码非 0** |
| `status == src_updated` 且源 mtime 仍未变 | 无论 size 是新的值、还是又回到了旧 baseline，都继续 `GateSrcUpdated`（信号持续到成功同步） |

> 注意：`status=src_updated` 是持续到成功同步的“未解决”标记。mtime 未变时，即使 size 又变回旧
> baseline，也不会回到 `GateSkip`——仍判 `GateSrcUpdated`，**不发第二层 Head、不复制、继续告警**。

> `size` 来自同一个 listing，**不增加任何 API 调用**。`src_updated` 覆盖的是「源端内容被保留
> mtime 的方式覆盖过」（`cp -p` / `rsync -t` / `touch -r` / tar 解压 / 原地改写）——以前这条路径
> 直接 `GateSkip`，源目不一致完全静默。详见
> [源端保留 mtime 覆盖的检测（src_updated）与验证](#源端保留-mtime-覆盖的检测src_updated与验证)。

`dst_missing` 的理由：目标端的删除可能是业务上主动的，复制回来等于复活已删除的数据；
所以只把它记录下来让用户查明细表（`status='dst_missing'`）后自行决定是否用 `--force-update` 补回。
判定用的是 listing 阶段已经对齐好的 dst key，**不会额外产生 Head 调用**。

`src_updated` 同理**不自动覆盖**：目标端可能已被应用改写，自动覆盖一旦判错就是静默毁数据；
只报不改，由用户/应用用 `--files-from` + `--force-update` 决定是否补。

**但「不自动补复制」不等于「这次运行算成功」**：出现 `dst_missing` 时 job 记 `failed`、
进程**退出码非 0**，并保留 checkpoint。理由是这些对象确实没有同步到位，
而收尾告警只在有人读日志时才可见——nohup / cron / 编排系统按退出码判断，
退出码 0 会让「目标端被删掉 N 个对象」这件事在自动化里完全隐形。
（若全部对象都被判 dst-missing，更可能是源/目标 key 空间不一致——典型原因是 `file://`
源 URL 少了尾斜杠——收尾会额外提示检查 SRC/DST 是否都带尾斜杠。）

查询由 `prefetchGateRecords` 批量预取（每批 500 个 key 一次 IN 查询，50ms 出批），
避免逐对象 SELECT 的 N+1 开销，且 DB 查询与 listing 并行。

**第二层（目标端实时门卫）** `secondGate(obj, dstObj, forceUpdate)`：

`produce()` 在把对象交给 `secondGate` 之前，对通过第一层且非 `--force-update` 的对象调用
`headWithRetry(dst, key)`（最多 3 次），**即使目标端 listing 没有同 key 也会 Head**，防止 listing
期间应用新写目标端的数据被覆盖。若 Head 返回对象，则用实时 mtime/size 替换 listing 快照里的 `dstObj`。
Head 返回不存在时按目标端不存在处理（`--existing` 下按约定跳过）；Head 重试后仍失败时该对象记 `failed`、
写入 failed gate 记录，**不覆盖目标端**，并让本轮退出码非 0。

| 条件 | 决策 |
|------|------|
| 目标端 Head 确认不存在且未开 `--existing` | 发送 |
| 目标端 Head 确认不存在且开了 `--existing` | 跳过 |
| 目标端 Head 失败 | 记 failed，不覆盖 |
| `--force-update` | 发送并覆盖 |
| `dst.mtime >= src.mtime` | 跳过，保护目标端被应用新写入的数据 |
| `dst.mtime < src.mtime` | 发送 |

注意：第二层只对比 mtime 不对比 size（启用 gate 后同 key 决策由两层 gate 接管，
`--update` 不再参与）。写入侧 `RecordSuccess/RecordFailure/RecordSkip` 先进入
`GateRecordBuffer`（默认 500 条或 1 秒批量 UPSERT 到 gate 表），正常退出、信号退出都会 flush。
`RecordSkip` 只记录诊断信息：`diff=true` 表示目标端存在且 size 与源不一致；
这类对象在收尾时还会额外打印**分叉汇总告警**（见下文专节），不再只是写进 DB。

**关键语义**：gate 表视为迁移事实来源——成功同步且源 mtime 未变的对象，即使目标端
后来被改坏，后续增量同步也会直接跳过、不会自愈；目标端对象被**删除**时也不会自动补复制，
而是记 `dst_missing` + 收尾告警。需要强制重建时使用 `--force-update`，或清空 gate 表。

**gate 表名不可指定**：表名恒为 `sync_records_v2_<md5(src.String()|dst.String())[:8]>`，
完全由源端与目标端 URL 决定（`--gate-table` 已删除）。同一对 src/dst 的多次运行
必然落在同一张表上，天然跨运行共享门卫记录（`--db` 当前不支持 `--worker`）；不同的 src/dst 组合各用各的表，
不会互相污染。

**gate 表结构**（库 `juicefs_gate`，表 `sync_records_v2_<hash>`）：`id`（自增主键）、`key_hash`（key 的 MD5，
唯一索引，用于查询与去重）、`key`、`source_mtime`（DATETIME，秒级精度，为兼容老 MySQL
不保留毫秒）、`source_size`、`target_size`、`diff`、`status(success/failed/skipped)`、
`error_msg`、`updated_at`。自增主键 + `key_hash` 唯一索引兼容老版本 MySQL 的 767 字节
索引上限；若 gate 表是早期版本创建的（以 `key` 为主键），需手动 `DROP TABLE` 后重新运行，
程序检测到旧结构时会提示并回退 no gate。

**schema 检测的兜底**：判定「是不是旧 schema」时先查 `information_schema.COLUMNS`，
读不到元数据（受限账号常见）时再直接 `SELECT key_hash FROM t LIMIT 1`，
只有 MySQL 明确报 `1054 Unknown column` 才认定是旧 schema —— 否则会把刚建好的新表误判成旧 schema。

**可观测性**：收尾固定打印 `Gate records: N saved, M dropped`；`M > 0` 时追加
「dropped M record(s) because the DB write failed」告警；门卫本该启用却没启用时打印
`Two-layer gate was NOT active for this run …`；门卫启用但一条没写时打印
`Two-layer gate was active but wrote no records while N object(s) were copied …`；
出现 `dst_missing` 时打印汇总告警并提示查明细表 / 用 `--force-update` 补回；
出现「第二层跳过且目标端大小与源不一致（源目内容已分叉）」时打印**分叉汇总告警**，
见 [第二层 gate 跳过的源目分叉告警与验证](#第二层-gate-跳过的源目分叉告警与验证)；
出现 `src_updated`（源端 mtime 未变但 size 变了）时打印汇总告警 + 前 20 样本，并让**退出码非 0**，
见 [源端保留 mtime 覆盖的检测（src_updated）与验证](#源端保留-mtime-覆盖的检测src_updated与验证)；
第一层快速路径跳过数 > 0 时打印一行 INFO，说明这批对象的内容一致性本次未验证。
初始化阶段还会做一次**写权限探测**（事务里写一行哨兵再回滚），账号没有 INSERT/UPDATE 权限时
启动期就报错，而不是等到收尾才发现记录全丢。

### 四种持久化机制对照

| 机制 | 存到哪里 | 粒度 | 生命周期 | 用途 |
|------|----------|------|----------|------|
| gate 表 | MySQL `juicefs_gate` 库（`sync_records_v2_<hash>`，表名由 src/dst 唯一决定） | 每 key 一条（UPSERT） | 跨多次运行复用 | 增量跳过决策（事实来源） |
| job 明细表 | MySQL（`<jobs_db>.sync_jobs` + `<data_db>.objects_<job_id>`） | 每对象一行 | 每次运行一个 job | 迁移结果审计/统计 |
| checkpoint | 目标端对象存储 JSON 文件 | 前缀进度 + pending/failed/multipart | 单次运行（完成后删除） | 断点续传 |
| CSV | `--output` 指定的本地文件 | 每对象一行 | 单次运行 | scan 结果导出/审计 |

三种运行模式对应三组独立数据库：`sync_jobs` + `juicefs_sync`、`scan_jobs` + `scan_sync`、
`single_scan_jobs` + `single_scan`（`--flatten` 加 `--db` 时复用正常同步那组）。
明细表默认只记录 `copied` / `failed` 两种状态（`--db-record-status` 可调整，该参数
只作用于正常同步；scan / scan-single / flatten 模式始终全量落库，不受过滤）。
**例外**：`dst_missing` 与 `src_updated` 始终绕过白名单落库——这两个状态默认不在白名单里，
而它们恰恰是用户最需要能查出来的（一个意味着目标端被删了没补，一个意味着源端变了没同步）。

### 运行模式

| 模式 | 行为 | 访问目标端 |
|------|------|-----------|
| 正常同步（默认） | 复制/删除/校验 | 是 |
| `--scan` | src/dst 双 List 归并对比（零 Head 调用），输出 matches/differs/missing/extra | 只 List |
| `--scan-single` | 只 List 源桶，记录 key/size/storage_class | 否 |

> 「零 Head」指不逐对象 Head：只在显式给了 `--start` 时，`listAll` 会对起点 key 做一次
> `Head` 把它补进结果（`--scan` 源/目各一次，`--scan-single` 一次）。
| `--flatten` | 按文件名平铺到目标根目录（Head 驱动判重 + 复制） | 是 |

## 常用场景

1. **全量迁移 + 定期增量**

   ```bash
   juicefs sync --db mysql://user:pass@host:3306/juicefs_sync s3://src/ s3://dst/
   ```

   后续重跑同一命令即可增量：第一层 gate 命中直接跳过已同步对象。

   超大规模（几十亿对象）且**只补新文件、不更新已有文件**的增量迁移，
   用 `--ignore-existing` + 本地断点，例如：

   ```bash
   juicefs sync \
     --db mysql://user:pass@host:3306/juicefs_sync \
     --ignore-existing \
     --enable-checkpoint \
     --checkpoint-file /data/jfs-checkpoint \
     --checkpoint-interval 30s \
     --threads 20 --list-threads 5 \
     s3://src-bucket/ s3://dst-bucket/
   ```

   中断后重跑同一命令从本地断点续传；扫描/复制统计查 `sync_jobs.sync_jobs` 汇总行
   （`total_objects` 为扫描数，`copied_objects` 为复制数，明细表只记 copied/failed）。

   nohup 后台运行时同样能看到进度：无 TTY 时每 10 秒向 stderr 输出一行
   `Progress: scanned=... copied=... skipped=...`（在 nohup.out 里，`tail -f nohup.out` 可看），
   同时 `sync_jobs` 汇总行每 10 秒更新实时计数，可随时查库。

2. **迁移期间应用已切写到目标端（双写保护）**

   目标端 mtime 更新的对象会被第二层 gate 跳过，避免覆盖应用新写入的数据；
   需要强制以源为准时加 `--force-update`。

3. **数据盘点与审计**

   ```bash
   juicefs sync --scan --output audit.csv s3://src/ s3://dst/   # 源目对比
   juicefs sync --scan-single --output inventory.csv s3://src/  # 单桶清单
   ```

   只扫某个前缀（字符串前缀匹配，如 `[a_atta` 开头的所有 key）并保留完整 key：

   ```bash
   # 不加尾斜杠 = 字符串前缀匹配：[a_attaXYZ、[a_atta/foo 都会扫到
   juicefs sync --scan-single --full-key --output atta.csv 's3://mybucket/[a_atta'
   ```

   `--full-key` 时 CSV/DB 记录完整 key；默认记录去掉前缀后的相对 key。

4. **扁平化迁移（去掉目录层级）**

   ```bash
   # NAS/本地目录 → COS，所有文件按文件名平铺到桶根目录
   juicefs sync --flatten --ignore-existing -p 50 \
     --db mysql://user:pass@host:3306/juicefs_sync \
     file:///mnt/nas/FSD_D19_02/ cos://yourbucket/
   ```

   如 `100/100022093000/1000220930000001A.dat` → `cos://yourbucket/1000220930000001A.dat`。

   flatten 是独立的 Head 驱动模式（逐对象 Head 目标端判重，不走列表归并）：
   默认按 size 判重（同 size 跳过）；`-u` 按 mtime（源更新则重传，目标更新则跳过）；
   `--ignore-existing` 已存在即跳过；`--force-update` 强制重传；`--dry` 可预览
   （**注意**：本例带了 `--db`，而 `--dry` 与 `--db` 互斥 —— 要预览就得去掉 `--db`）。
   复制后保留源 mtime。不同目录下的同名文件报冲突记 `failed`（不覆盖已有对象）。
   目标端 Head 的瞬时限流/超时自动重试（最多 3 次，404 不重试）；重试耗尽记
   `failed` 且不覆盖已有对象（不会把 Head 失败误当成"目标不存在"）。
   `--bwlimit` / `--traffic-control-url` 照常生效；`--limit` / `--max-failure`
   照常生效；`--check-change` 会在复制后校验源对象在传输期间未被修改，不通过记 `failed`；
   多线程并发处理（`--threads`），每 1000 个对象输出一次进度。
   `--links` / `--inplace` 在 flatten 模式下目前不生效。
   加 `--db` 时明细表 `source_key` 为源端完整路径、`target_key` 为扁平后的 key，
   有 `failed` 时命令返回非 0、任务记为失败。
   不能与 `--delete-dst` / `--check-all` / `--check-new` / `--scan` /
   `--scan-single` / `--dirs` / `--worker` /
   `--start` / `--end` / `--checkpoint-file` / `--enable-checkpoint` / `--files-from` 组合。

5. **多节点分布式同步**

   ```bash
   # 管理节点
   juicefs sync --worker host1,host2 s3://src/ s3://dst/
   ```

   > `--db` 不能与 `--worker` / `--manager` 同用：DB 明细与 gate 记录按进程产生，
   > 无法跨 worker 汇总；该组合会在启动时直接报错，而不是写出互相矛盾的多个 job。

6. **加密迁移**

   ```bash
   juicefs sync --encrypt-rsa-key my.pem s3://src/ s3://dst/        # 目标端加密
   juicefs sync --decrypt-rsa-key my.pem s3://src/ s3://dst/        # 源端解密
   ```

   支持 `aes256gcm-rsa`（默认）、`chacha20-rsa`、`sm4gcm`（`--encrypt-algo` / `--decrypt-algo`）。

## 完整参数参考

> `--verbose` / `--quiet` 是**根命令的全局 flag**，必须写在 `sync` 之前（`juicefs --verbose sync …`）；写在 `sync` 后面会被当成 unknown flag 直接 FATAL。
> 两者都会关闭进度条并改为每 10 秒打一条文本进度 —— 无 TTY（nohup / 管道）时本来就走文本进度。

### 选择过滤（SELECTION）

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `--start` / `-s` | — | 起始 key |
| `--end` / `-e` | — | 结束 key |
| `--include` / `--exclude` | — | 基于模式的过滤（可多值） |
| `--match-full-path` | false | 按完整路径匹配过滤规则 |
| `--max-size` / `--min-size` | — | 按大小过滤 |
| `--max-age` / `--min-age` | — | 按对象年龄过滤 |
| `--start-time` / `--end-time` | — | 按修改时间过滤（`2006-01-02 15:04:05`） |
| `--limit` | -1 | 最多处理的对象数（-1 不限，0 不处理） |
| `--update` / `-u` | false | 只按 mtime 判断：源 mtime 比目标新才复制，相等或更旧跳过（按秒比较，不是“内容变化就复制”）；gate 生效时不参与同 key 决策 |
| `--force-update` / `-f` | false | 总是覆盖已有文件 |
| `--existing` | false | 跳过目标端不存在的新文件 |
| `--ignore-existing` | false | 跳过目标端已存在的文件 |
| `--files-from` | — | 从文件读取要同步的对象 key（也支持 `dir/` 目录前缀行）；单个 key 的 Head/读取错误会计入 `failed` 并使退出码非 0 |
| `--style` | 自动 | S3 寻址风格：path 或 virtual-host |

### 同步动作（ACTION）

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `--dirs` | false | 同步目录条目 |
| `--preserve-meta` | false | 保留 Content-Type 与用户自定义元数据 |
| `--transform-meta` | false | 迁移时改写用户元数据：把 `ecs_meta_version` 重命名为 `ecs-meta-version`，并用源端 LastModified 补一个 `last-modify-time`（`2006-01-02 15:04:05`）。**必须与 `--preserve-meta` 同用**，否则启动即 FATAL |
| `--links` / `-l` | false | 符号链接按符号链接复制 |
| `--inplace` | false | 直接写目标文件（跳过临时文件 + rename） |
| `--delete-src-after` | false | 处理成功后删除源对象 |
| `--delete-dst` | false | 删除目标端多余对象 |
| `--check-all` | false | CRC32C 校验所有文件完整性；会自动关闭本轮两层 gate，走无门卫校验逻辑（`--gate=on` 时直接报错）。**与 `--update` 互斥（启动报错）**：旧版目标端更新时普通分支会先跳过该对象、不做校验 |
| `--check-new` | false | 校验新复制文件的完整性 |
| `--check-change` | false | 校验源文件同步期间是否变化（`--flatten` 模式同样生效） |
| `--max-failure` | -1 | 失败 N 次后中止（-1 不限） |
| `--dry` | false | 试运行，不实际写入（正常同步不复制；flatten 不复制）。**不能与 `--db` 同用**（会写 gate 表与明细表）；启用 checkpoint 时本轮会忽略断点，不读写也不删除旧 checkpoint |
| `--enable-checkpoint` | false | 启用断点续传（保存 prefix 进度、pending/failed、multipart 与未解决的 `src_updated`/`dst_missing` key） |
| `--checkpoint-force-reset` | false | 从头开始并覆盖已有断点 |
| `--checkpoint-interval` | 10s | 断点保存间隔（每隔 N 秒把当前进度快照保存一次） |
| `--checkpoint-file` | — | 把断点存到本地目录 `DIR` 而不是目标桶（单机模式，需配合 `--enable-checkpoint`） |
| `--mountpoint` | — | 卷挂载点（用于跟随符号链接） |

### 数据库与扫描（DB / SCAN）

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `--db` | — | MySQL 连接串，记录同步结果；DSN 里的库名对 gate 无影响（gate 库 `juicefs_gate` 由程序自建） |
| `--db-record-status` | copied,failed | 明细表只记录指定状态（只作用于正常同步；scan/scan-single/flatten 始终全量落库） |
| `--gate` | auto | 两层 gate 开关：`auto` 随 `--db` 自动启用（`--check-all` 时自动关闭本轮 gate）、`on` 初始化失败即致命且与 `--check-all` 互斥、`off` 不启用；gate 表名由 src/dst 自动决定，不可指定 |
| `--scan` | false | 对比模式（双 List 归并，零 Head 调用） |
| `--scan-single` | false | 单桶扫描模式（只 List 源桶） |
| `--flatten` | false | 按文件名平铺到目标根目录（独立 Head 驱动模式）；同名冲突 / Head 失败记 failed 不覆盖；支持 `--bwlimit`、`--limit`/`--max-failure`、`--check-change`；与删除/校验/scan/worker/断点/范围类参数互斥。`--links`/`--inplace` 在 flatten 下目前不生效 |
| `--output` | — | scan 结果导出 CSV（配合 `--scan` / `--scan-single`） |
| `--full-key` | false | `--scan-single` 结果记录完整 key（含 URL 前缀），默认记录相对前缀的 key |

### 存储与性能（STORAGE）

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `--threads` / `-p` | 10 | 并发线程数 |
| `--list-threads` | 1 | 并行 List 线程数；使用 `--start`/`--end` 时自动退回单线程 listing，保证范围过滤精确 |
| `--list-depth` | 1 | 并行 List 的目录层级 |
| `--bwlimit` | 0 | 带宽上限（Mbps，0 不限） |
| `--traffic-control-url` | — | 全局流量控制服务地址 |
| `--storage-class` | — | 目标端存储类 |
| `--no-https` | false | 不使用 HTTPS |
| `--encrypt-rsa-key` / `--decrypt-rsa-key` | — | 目标端加密 / 源端解密的 RSA/SM2 私钥（PEM） |
| `--encrypt-algo` / `--decrypt-algo` | aes256gcm-rsa | 加密算法：`aes256gcm-rsa` / `chacha20-rsa` / `sm4gcm` |

### 集群与可观测（CLUSTER / METRICS）

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `--worker` | — | 工作节点主机列表（逗号分隔） |
| `--manager` | — | 管理节点地址（worker 节点使用） |
| `--manager-addr` | — | 与 worker 通信的本机地址 |
| `--metrics` | — | Prometheus 指标监听地址（如 `127.0.0.1:9567`） |
| `--consul` | — | Consul 注册地址 |

## MySQL 数据表详解

`--db` 打开后会写 **7 个库**（库名是代码里的硬编码常量，**`--db` URL 里的库名不生效**），
分三类用途：job 汇总、对象明细、gate 账本。

| 库 | 表 | 谁用 | 生命周期 |
|----|----|------|----------|
| `sync_jobs` | `sync_jobs` | 正常同步 / `--flatten` | 每库一张表，每行一次运行 |
| `juicefs_sync` | `objects_<job_id>` | 同上 | **每次运行新建一张表** |
| `scan_jobs` | `sync_jobs` | `--scan` | 每库一张表 |
| `scan_sync` | `objects_<job_id>` | `--scan` | 每次运行新建 |
| `single_scan_jobs` | `sync_jobs` | `--scan-single` | 每库一张表 |
| `single_scan` | `scan_<job_id>` | `--scan-single` | 每次运行新建（简化 schema） |
| `juicefs_gate` | `sync_records_v2_<hash>` | **两层 gate，所有模式共用** | 跨运行复用（UPSERT 每 key 一行） |

所有库和表都由程序 `CREATE ... IF NOT EXISTS` 自己建，用户不需要预先建库建表。
`juicefs_gate` 尤其如此：账号没有建库权限时，只要这个库已存在且账号能访问，程序就打
WARNING 继续跑（见 [gate 权限语义与验证](#gate-权限语义与验证)）。

### 表结构

#### 1. `<jobs_db>.sync_jobs` —— 每次运行一行

```sql
CREATE TABLE IF NOT EXISTS `<jobs_db>`.`sync_jobs` (
  id              VARCHAR(128) PRIMARY KEY,
  src_url         TEXT NOT NULL,
  dst_url         TEXT NOT NULL,
  start_time      DATETIME,
  end_time        DATETIME,
  total_objects   BIGINT DEFAULT 0,
  copied_objects  BIGINT DEFAULT 0,
  skipped_objects BIGINT DEFAULT 0,
  failed_objects  BIGINT DEFAULT 0,
  deleted_objects BIGINT DEFAULT 0,
  total_bytes     BIGINT DEFAULT 0,
  status          VARCHAR(16) DEFAULT 'running'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
```

| 列 | 说明 |
|----|------|
| `id` | job ID，形如 `<目标名>_<时间戳>`，见下方命名规则 |
| `src_url` / `dst_url` | 源/目标 URL，由存储后端的 `String()` 生成。多数后端只含 host/bucket；`cifs` / `nfs` / `sftp` 会带**用户名**（不含密码） |
| `start_time` / `end_time` | 运行起止；`end_time` 为零值时存 `NULL` 而不是 `0001-01-01` |
| `total_objects` 等 6 个计数 | 汇总计数，**运行中每 10 秒原位更新一次**（只改计数，不动 `status`/`end_time`） |
| `status` | `running` / `completed` / `failed` |

> 计数口径（按当前代码）：
> - `total_objects` 与日志 `Found` 相同，是本轮纳入处理范围的源对象加已看到的 `extra`，
>   **不是纯源端对象数**；会受排除规则、`--limit` 和 checkpoint 续跑范围影响。续跑只统计本轮实际处理量，不回填上一轮计数。
> - `failed_objects` 只包含 `failed` 对象，**不含 lost、`src_updated`、`dst_missing`**；`skipped_objects` 则包含后两者的跳过项。
>   因此判断 job 成败要看 `status`，不能只看 `failed_objects`。`src-updated`/`dst-missing` 与日志 `skipped` 也不是互斥项。
> - `checked` 表示本轮成功完成校验的唯一对象数：`--check-all` 复制后的复验仍执行，但不再重复增加 `checked/checkedBytes`。
> - 信号中断的 `EndJob` 会写 total/copied/skipped/failed/deleted/bytes（包含 `failed`、`deleted`），
>   但读取发生在 worker 停止前，仍是**时点快照**；中断收尾不写 lost 明细。要最终验收应重跑并看新 job。

> `failed` 的判定：出现失败对象、lost 对象、`dst_missing`、`src_updated` 或 DB 收尾失败等情况即记 `failed`。

#### 2. `<data_db>.objects_<job_id>` —— 每次运行一张表

正常同步、`--flatten`、`--scan` 三种模式共用这张结构（只是落在不同库）：

```sql
CREATE TABLE IF NOT EXISTS `<data_db>`.`objects_<job_id>` (
  id            BIGINT AUTO_INCREMENT PRIMARY KEY,
  source_key    VARCHAR(2048) NOT NULL,
  target_key    VARCHAR(2048),
  size          BIGINT DEFAULT 0,
  storage_class VARCHAR(64),
  status        VARCHAR(16) NOT NULL,
  error_msg     TEXT,
  source_mtime  DATETIME,
  target_mtime  DATETIME,
  start_time    DATETIME,
  end_time      DATETIME,
  INDEX idx_status (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
```

**不是每种模式都写每一列**——`storage_class` / `source_mtime` / `target_mtime` 只有 scan 系列会填：

| 列 | 正常同步 / `--flatten` | `--scan` | `--scan-single` |
|----|:---:|:---:|:---:|
| `source_key` | ✅ | ✅（目标端多余的行留空） | ✅ |
| `target_key` | ✅ | ✅ | — 表里没这列 |
| `size` | ✅ | ✅ | ✅ |
| `storage_class` | — | — | ✅ |
| `status` | ✅ | ✅ | — 表里没这列 |
| `error_msg` | ✅（失败原因 / `dst_missing` / `src_updated` 说明） | — | — |
| `source_mtime` | — | ✅ | ✅ |
| `target_mtime` | — | ✅ | — |
| `start_time` / `end_time` | ✅ | ✅ | — |

所以**正常同步的明细表里 `source_mtime` / `target_mtime` 恒为 NULL**——想查某个 key 的
mtime 变化得去 gate 表（`source_mtime`）。

#### 3. `<single_scan_db>.scan_<job_id>` —— 单桶盘点（简化 schema）

`--scan-single` 只 List 源桶、零 Head，所以表结构也最简：

```sql
CREATE TABLE IF NOT EXISTS `<data_db>`.`scan_<job_id>` (
  id            BIGINT AUTO_INCREMENT PRIMARY KEY,
  source_key    VARCHAR(2048) NOT NULL,
  size          BIGINT DEFAULT 0,
  storage_class VARCHAR(64),
  source_mtime  DATETIME
) ENGINE=InnoDB AUTO_INCREMENT=1 DEFAULT CHARSET=utf8mb4
```

没有 `status` / `target_key` / `error_msg` / 时间戳——`RecordObject` 对单桶模式走**单独的
INSERT 语句**，只写上面 4 列。

#### 4. `juicefs_gate.sync_records_v2_<hash>` —— gate 账本

```sql
CREATE TABLE IF NOT EXISTS `sync_records_v2_<hash>` (
  id           BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  key_hash     CHAR(32) NOT NULL,
  `key`        TEXT NOT NULL,
  source_mtime DATETIME NOT NULL,
  source_size  BIGINT DEFAULT 0,
  target_size  BIGINT DEFAULT 0,
  diff         BOOLEAN DEFAULT FALSE,
  status       VARCHAR(16) NOT NULL,
  error_msg    TEXT,
  updated_at   DATETIME NOT NULL,
  UNIQUE KEY uk_key_hash (key_hash),
  INDEX idx_gate (status, source_mtime)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
```

| 列 | 说明 |
|----|------|
| `key_hash` | `key` 的 MD5 hex（定长 32 字节），**唯一索引建在它上面**，查询与 UPSERT 去重都靠它 |
| `key` | 对象原始 key（上限 1024 字节，所以用 `TEXT`） |
| `source_mtime` / `source_size` | **上次成功同步时**源端的 mtime / size——第一层 gate 的比对基线 |
| `target_size` | 最近一次发现目标端存在时的大小（诊断字段）。注意**成功记录里恒为 0** |
| `diff` | 源目大小不一致（仅 `status='skipped'` / `'src_updated'` 时有意义） |
| `status` | `success` / `failed` / `skipped` / `src_updated`，见下方取值速查 |
| `error_msg` | 失败原因；`src_updated` 时记录「源端大小 X → Y」或「size 回到旧 baseline、仍未解决」说明 |
| `updated_at` | 本行最后写入时间 |

> `source_mtime` 是 `DATETIME`（**不保留毫秒**，为兼容老 MySQL）。所以第一层比对时会把对象
> mtime 截断到秒——否则亚秒级 mtime（如本地文件系统）永远判为「mtime 变了」，第一层永不命中。

### 命名规则

| 名字 | 规则 |
|------|------|
| job ID | `<目标名>_<YYYYMMDDHHMMSS><微秒6位>`。目标名取 dst URL 的 host 首段 + path（`/`→`_`），非 `[A-Za-z0-9_]` 字符统一转 `_`；**超过 32 字符时截断成 `<前16位>_<dstURL的md5前8位>`**，因为 MySQL 表名上限 64 字符而 `StartJob` 还要加 `objects_` 前缀 |
| 明细表名 | `objects_<job_id>`，job ID 里的 `-` / `.` 转 `_` |
| 单桶表名 | `scan_<job_id>`，同上 |
| gate 表名 | `sync_records_v2_<md5(src.String() + "|" + dst.String())[:8]>`——**只由 src/dst 决定，恒定不变**，所以同一对源目多次运行复用同一张表 |

gate 表名可以提前算出来：

```bash
printf '%s' "minio://127.0.0.1:9100/srcbucket/|minio://127.0.0.1:9200/dstbucket/" | md5 -q | cut -c1-8
```

### 为什么 gate 表这样设计

- **`key_hash` 唯一索引而不是直接给 `key` 建索引**：老版本 MySQL（InnoDB 行格式
  REDUNDANT/COMPACT，如 MySQL ≤5.6 / MariaDB ≤10.1）索引列上限 767 字节，utf8mb4 的
  `VARCHAR(768)` 做索引需要 3072 字节，会报 **Error 1709**。`key_hash` 是定长 32 字节的
  MD5 hex，任何版本都能建唯一索引，同时承担两个职责：① 按 key 快速查询 ② `ON DUPLICATE
  KEY UPDATE` 的去重触发。
- **`key` 用 `TEXT` 而不是 `VARCHAR(768)`**：对象 key 上限是 1024 字节，超长 key 会让 INSERT
  报 **Error 1406**，而 gate 记录是**按批写**的——一条超长会连坐整批被丢弃，导致门卫对长 key
  永久失效、每次都退回目标端 Head。唯一索引在 `key_hash` 上，所以 `TEXT` 不影响索引。
  **老表需要手动 `DROP TABLE` 后重建才会生效**。
- **`idx_gate (status, source_mtime)`**：第一层的批量预取按 key_hash 查，这个索引主要服务于
  人工排查（`WHERE status='src_updated'` 之类）。

### status 取值速查

| 表 | 取值 | 含义 |
|----|------|------|
| `sync_jobs.status` | `running` | 运行中（计数每 10 秒更新） |
| | `completed` | 正常结束 |
| | `failed` | 有失败 / lost / `dst_missing` / `src_updated` 对象 |
| `objects_*.status` | `copied` / `skipped` / `failed` / `deleted` | 正常同步与 flatten 的结果 |
| | `dst_missing` | gate 说同步过，但目标端对象已不存在（**不自动补复制**） |
| | `src_updated` | 源端 mtime 未变但 size 变化/回到旧 baseline 且仍未解决（**不复制**） |
| | `lost` | 已扫描但运行结束时没被处理（如 `--max-failure` 中止） |
| | `missing` / `differs` / `matches` / `extra` | `--scan` 的四种对比结果 |
| `sync_records_v2_*.status` | `success` | 上次同步成功，第一层的比对基线 |
| | `failed` | 上次失败，带 `error_msg` |
| | `skipped` | 被第二层保护跳过；`diff=1` 表示源目大小已分叉 |
| | `src_updated` | 源端变了但没复制；**故意保持旧的 `source_mtime`/`source_size`** 让告警持续（size 回到旧 baseline 也不自动清除） |

> `firstGate` 只把 `success` / `src_updated` 当作「有有效基线」继续走 mtime+size 比对，
> 其余状态一律放行第二层。`src_updated` 必须留在白名单里——否则这些对象每轮运行都发一次
> 目标端 Head，第一层快速路径对它们永久失效，且第二层会把状态改写成 `skipped`、语义丢失。

### 常用查询

```sql
-- 本次运行的整体进度（运行中也能查）
SELECT total_objects, copied_objects, skipped_objects, failed_objects
FROM sync_jobs.sync_jobs WHERE id = '<job_id>';

-- 源端已更新但没同步的 key（确认目标端是旧副本后，用 --files-from + --force-update 补）
SELECT `key`, source_size, error_msg, updated_at
FROM juicefs_gate.sync_records_v2_<hash> WHERE status = 'src_updated';

-- 源目已分叉（目标端被应用改写，被第二层保护跳过）
SELECT `key`, source_size, target_size FROM juicefs_gate.sync_records_v2_<hash>
WHERE status = 'skipped' AND diff = 1;

-- 目标端被外部删除、没自动补复制的 key
SELECT source_key, error_msg FROM juicefs_sync.objects_<job_id>
WHERE status = 'dst_missing';

-- 最近几次运行
SELECT id, status, total_objects, copied_objects, skipped_objects, failed_objects
FROM sync_jobs.sync_jobs ORDER BY id DESC LIMIT 10;
```

> `sync_jobs.start_time` 只有秒精度，同秒两次运行按它排序会撞——**按 `id` 排序**取最后一条。

### 注意事项

- `--flatten` 加 `--db` 时使用**正常同步**的 job 表与明细表：flatten 的复制/跳过/失败分别计入
  `copied_objects` / `skipped_objects` / `failed_objects`。
- `StartJob` 失败会**直接返回错误**，不会继续跑然后静默丢明细。
- 明细表默认只写入 `copied` 和 `failed` 两种状态，`skipped` 不写入，可显著降低
  `--ignore-existing` 场景下的 MySQL 压力；`--db-record-status` 可调整
  （如 `--db-record-status=copied,skipped,failed,deleted` 恢复旧行为）。
  该参数只作用于正常同步路径；scan/scan-single、flatten 模式始终全量落库，不受过滤。
  **例外**：`dst_missing` 与 `src_updated` 始终绕过白名单落库——这两个状态默认不在白名单里，
  而它们恰恰是用户最需要能查出来的。
- gate 表与 job 表的区别：gate 表**跨运行复用**（UPSERT 每 key 一行），job 明细表**每次运行新建**。
- gate 表**不自动清理**；对象明细写入走 `AsyncDbService`（非阻塞 channel + 批量事务 INSERT，
  每 2000 条一批、500 条一个 Exec，flush 失败保留 batch 重试、3 次失败丢弃并告警）。
- 明细表也是**不自动清理**的——每次运行一张新表，迁移几十轮后会累积大量 `objects_*` 表，
  需要自行归档或删除。

## gate 权限语义与验证

### 权限语义

| 账号情况 | 行为 |
|---|---|
| 有建库 + 建表 + 写权限 | 正常：程序自己建 `juicefs_gate` 库和 gate 表 |
| **没有建库权限，但库已存在且账号能访问** | **继续运行** + WARNING：`The DB account is not allowed to create database "juicefs_gate" (Error 1044 …) — continuing because "juicefs_gate" already exists and this account can use it. Pre-create it yourself if it is ever dropped.` |
| 库不存在 / 账号连这库也没权限 | 致命，报错同时给出「建库被拒 1044」和「库不可用 1049/1044」两个原因 |
| 没有建表权限 | 致命（`CREATE command denied`） |
| 没有写权限（INSERT/UPDATE） | 启动期写探测致命（`write probe on gate table …`）。探测语句与生产 upsert 同形（带 `ON DUPLICATE KEY UPDATE`），因为 MySQL 对该语句的授权检查是静态的：即使不命中重复键也要求 UPDATE 权限，只探纯 INSERT 会漏判「有 INSERT 没 UPDATE」的账号 |
| 没有读权限（SELECT） | 启动期读探测致命（`read probe on gate table …`）。注意：账号对表有任意权限时 `information_schema.COLUMNS` 就能看到列，`checkSchema()` 会直接通过，所以必须单独探一次真实 SELECT；缺 SELECT 时 `ON DUPLICATE KEY UPDATE x = VALUES(x)` 也会因引用列需要 SELECT 权限而整批写失败 |
| MySQL 不可达（非权限问题） | `--gate auto` 仍降级 + `Two-layer gate was NOT active`；`--gate on` 致命 |

决策实现在 `pkg/sync/db/privilege.go`：`ensureDatabase()`（建库被拒 → 探测库是否可用 → 可用则 WARNING 继续）、
`gateSchemaDecision()`（旧 schema 判定）、`probeGateRead()`（读权限探测）、`probeGateWrite()`（写权限探测）；
明细侧 `createDatabases()` 走同一个 `ensureDatabase()`。

**两条探测缺一不可**（实测）：只探写不探读时，缺 SELECT 的账号会打印 `Two-layer gate enabled`、
运行期每批 `prefetchGateRecords` 报 1142 后降级（第一层 100% 空转），而且 upsert 也因
`Error 1143 SELECT command denied … for column` 整批失败，收尾 `0 saved, N dropped`、退出码仍是 0；
只探纯 INSERT 时，缺 UPDATE 的账号同样是「启动通过 → 收尾 `Error 1142 UPDATE command denied` → 0 saved」。
两条都是「看起来成功、gate 表永远空」——下一轮全部对象退回目标端 Head。

### MySQL 授权规则（实测，MySQL 26.10.0）

- 表级 `GRANT` 里**含 `CREATE`** 时，可以对「库不存在 / 表不存在」的对象授权。
- 表级 `GRANT` 里**不含 `CREATE`** 时，表必须已存在，否则 `GRANT` 直接报 `ERROR 1146`。
- `CREATE DATABASE IF NOT EXISTS x` 即使 x 已存在也会做权限检查：没有建库权限一律报 `1044`。
- 库不存在时带库名的连接报 `1049`；库存在但账号无权访问报 `1044`。
- 表级授权账号能否「连上这个库」：授权含 `CREATE`，或表已存在 → 能连；只有 DML 且表不存在 → 连不上。

### 验证环境

| 角色 | 地址 | 说明 |
|---|---|---|
| 源端 MinIO | `127.0.0.1:9100` | 桶 `g-src`：`a.txt` 13B / `b.txt` 13B / `c.txt` 15B，mc alias `src` |
| 目标端 MinIO | `127.0.0.1:9200` | 桶 `rf-gv1-*`，每条命令一个空桶，mc alias `dst` |
| MySQL | `127.0.0.1:3310` | 独立实例（root 免密），与生产实例无关 |
| 二进制 | `./juicefs`、`./juicefs-negctl` | 后者是负向对照：把 `RecordSuccess` 调用点改成 `if gateBuf != nil && false`，用于验证「门卫启用但一条没写」的告警 |

#### 负向对照二进制怎么造（第 8 条要用）

`juicefs-negctl` 是构建产物、**不进 git**，用之前现编。正常二进制永远触发不了
`Two-layer gate was active but wrote no records …` 这条告警，只能靠故意改坏的版本验证：

```bash
cp pkg/sync/sync.go /tmp/sync.go.bak2
python3 - <<'EOF'
p='pkg/sync/sync.go'; s=open(p).read()
old = """				if gateBuf != nil {
					RecordSuccess(gateBuf, obj, 0)
				}"""
new = """				if gateBuf != nil && false { // NEGATIVE CONTROL: gate records suppressed
					RecordSuccess(gateBuf, obj, 0)
				}"""
assert s.count(old) == 1, "锚点不唯一，源码可能已变动"
open(p,'w').write(s.replace(old,new))
EOF
go build -o juicefs-negctl .
cp /tmp/sync.go.bak2 pkg/sync/sync.go      # 必须立刻还原源码
diff -q /tmp/sync.go.bak2 pkg/sync/sync.go  # 确认逐字节还原，无输出即一致
```

`assert` 失败说明锚点已不唯一（源码改过），**不要**强行编 —— 先看当前 `RecordSuccess` 调用点。
编完务必还原源码并用 `diff -q` 确认，否则会把改坏的 `sync.go` 一起提交。

### 前置准备

> gate 表名**不可指定**（`--gate-table` 已删除），恒为
> `sync_records_v2_<md5(src.String()|dst.String())[:8]>`。minio 的 `String()` 是
> `minio://<host:port>/<bucket>/`（去掉 scheme、带尾斜杠），所以表名可以在跑之前算出来，
> 受限账号的表级授权就落在这些自动表名上。下面的 `GT` 函数与
> `pkg/sync/db/gate_record.go` 的 `ResolveGateTableName` 完全一致
> （macOS 用 `md5 -q`；Linux 换成 `md5sum | cut -d' ' -f1`）。

```bash
mc alias set src http://127.0.0.1:9100 minioadmin minioadmin
mc alias set dst http://127.0.0.1:9200 minioadmin minioadmin
for b in h2 f1 f2 h1 b1 b2 c d h4 h5 e1 efail e6 e7 g1 smoke2; do mc mb --ignore-existing "dst/rf-gv1-$b"; done
GT() { printf 'sync_records_v2_%s' "$(printf '%s' "minio://127.0.0.1:9100/g-src/|minio://127.0.0.1:9200/rf-gv1-$1/" | md5 -q | cut -c1-8)"; }
T_H1=$(GT h1); T_H2=$(GT h2); T_H4=$(GT h4); T_H5=$(GT h5); echo "自动表名: $T_H1 $T_H2 $T_H4 $T_H5"
mysql -h 127.0.0.1 -P 3310 -u root -e "DROP DATABASE IF EXISTS juicefs_gate; CREATE DATABASE IF NOT EXISTS juicefs_sync; CREATE DATABASE IF NOT EXISTS sync_jobs;"
mysql -h 127.0.0.1 -P 3310 -u root -e "DROP USER IF EXISTS 'gatelow'@'127.0.0.1'; CREATE USER 'gatelow'@'127.0.0.1' IDENTIFIED BY 'lowpass'; GRANT ALL PRIVILEGES ON juicefs_sync.* TO 'gatelow'@'127.0.0.1'; GRANT ALL PRIVILEGES ON sync_jobs.* TO 'gatelow'@'127.0.0.1'; FLUSH PRIVILEGES;"
mysql -h 127.0.0.1 -P 3310 -u root -e "DROP USER IF EXISTS 'gatewrite'@'127.0.0.1'; CREATE USER 'gatewrite'@'127.0.0.1' IDENTIFIED BY 'writepass'; GRANT ALL PRIVILEGES ON juicefs_sync.* TO 'gatewrite'@'127.0.0.1'; GRANT ALL PRIVILEGES ON sync_jobs.* TO 'gatewrite'@'127.0.0.1'; GRANT SELECT, CREATE, DROP, INDEX, ALTER ON juicefs_gate.* TO 'gatewrite'@'127.0.0.1'; FLUSH PRIVILEGES;"
mysql -h 127.0.0.1 -P 3310 -u root -e "DROP USER IF EXISTS 'tblgate'@'127.0.0.1'; CREATE USER 'tblgate'@'127.0.0.1' IDENTIFIED BY 'tpass'; GRANT ALL PRIVILEGES ON juicefs_sync.* TO 'tblgate'@'127.0.0.1'; GRANT ALL PRIVILEGES ON sync_jobs.* TO 'tblgate'@'127.0.0.1'; GRANT SELECT, INSERT, UPDATE, DELETE, CREATE ON juicefs_gate.$T_H1 TO 'tblgate'@'127.0.0.1'; FLUSH PRIVILEGES;"
mysql -h 127.0.0.1 -P 3310 -u root -e "DROP USER IF EXISTS 'tblgate2'@'127.0.0.1'; CREATE USER 'tblgate2'@'127.0.0.1' IDENTIFIED BY 'tpass2'; GRANT ALL PRIVILEGES ON juicefs_sync.* TO 'tblgate2'@'127.0.0.1'; GRANT ALL PRIVILEGES ON sync_jobs.* TO 'tblgate2'@'127.0.0.1'; GRANT SELECT, INSERT, UPDATE, DELETE, CREATE ON juicefs_gate.$T_H2 TO 'tblgate2'@'127.0.0.1'; FLUSH PRIVILEGES;"
mysql -h 127.0.0.1 -P 3310 -u root -e "DROP USER IF EXISTS 'tblread'@'127.0.0.1'; CREATE USER 'tblread'@'127.0.0.1' IDENTIFIED BY 'rpass'; GRANT ALL PRIVILEGES ON juicefs_sync.* TO 'tblread'@'127.0.0.1'; GRANT ALL PRIVILEGES ON sync_jobs.* TO 'tblread'@'127.0.0.1'; GRANT SELECT, CREATE ON juicefs_gate.$T_H4 TO 'tblread'@'127.0.0.1'; FLUSH PRIVILEGES;"
mysql -h 127.0.0.1 -P 3310 -u root -e "DROP USER IF EXISTS 'nopriv'@'127.0.0.1'; CREATE USER 'nopriv'@'127.0.0.1' IDENTIFIED BY 'nopass'; FLUSH PRIVILEGES;"
```

> 授权自检：每建完一个账号都 `SHOW GRANTS FOR '<user>'@'127.0.0.1'` 确认关键授权在，
> 否则 `mysql -e` 多语句遇错即停，会出现「账号其实没权限、用例却照样跑完」的假绿灯。
> 表级授权尤其要核对**自动表名**（`$T_H1` / `$T_H2` / `$T_H4` / `$T_H5`）真的出现在授权里。

> **重跑注意**：`mc mb --ignore-existing` 不会清空已有桶。同一套后缀跑第二遍时目标桶里已经有对象，
> 第 2/3/5/8/12/23 条依赖的「空桶 → 复制 3 个 → 3 saved」前提就不成立了（第 8 条负向对照尤其明显）。
> 重跑请把本节的 `gv1` 全部换成一个新后缀，或先 `mc rm --recursive --force dst/rf-gv1-<name>`。
> **换了后缀就等于换了目标桶名，表级授权里的自动表名也会跟着变**，所以 `GT` 那几行必须一起重跑。

### 23 条命令与预期

**1. H2 表级授权账号 + `juicefs_gate` 库不存在 → 直接报错退出**
预期：exit=1，关键行 `cannot create database juicefs_gate`；不应出现 `not allowed to create database`。

```bash
./juicefs sync --db "mysql://tblgate2:tpass2@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-h2
```

**第 1 条之后、第 11 条之前的中间准备**（第 11 条要「表已存在」才能走到建表阶段；第 1 条刚用完「库不存在」的现场）

预跑必须用**和第 11 条同一个目标桶** `rf-gv1-h5`，这样建出来的才是第 11 条要用的那张自动表；
预跑会把桶写满，所以最后把桶清回空（第 11 条在建表阶段就失败，不会复制）。

```bash
./juicefs sync --db "mysql://root@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-h5 # PRE：中间准备，不计入 23 条
mysql -h 127.0.0.1 -P 3310 -u root -e "DROP USER IF EXISTS 'tblnoc'@'127.0.0.1'; CREATE USER 'tblnoc'@'127.0.0.1' IDENTIFIED BY 'npass'; GRANT ALL PRIVILEGES ON juicefs_sync.* TO 'tblnoc'@'127.0.0.1'; GRANT ALL PRIVILEGES ON sync_jobs.* TO 'tblnoc'@'127.0.0.1'; GRANT SELECT, INSERT, UPDATE, DELETE ON juicefs_gate.$T_H5 TO 'tblnoc'@'127.0.0.1'; FLUSH PRIVILEGES;"
mc rm --recursive --force dst/rf-gv1-h5
```

**2. F1 root、DSN 不带库名 → 程序自己建 `juicefs_gate` + 表**
预期：exit=0，关键行 `Gate records: 3 saved, 0 dropped`；不应出现建库告警。

```bash
./juicefs sync --db "mysql://root@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-f1
```

**3. F2 DSN 里的库名不存在 → gate 仍成功（库名对 gate 无影响）**
预期：exit=0，关键行 `Gate records: 3 saved, 0 dropped`。

```bash
./juicefs sync --db "mysql://root@127.0.0.1:3310/whatever_gv1" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-f2
```

**4. A2 第 2 条同参数再跑 → 全跳过、不误报**
预期：exit=0，关键行 `skipped: 3 … copied: 0`。

```bash
./juicefs sync --db "mysql://root@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-f1
```

**5. H1 表级授权账号（无建库权限）+ 库已存在 → 继续运行并打 WARNING**
预期：exit=0，关键行 `not allowed to create database "juicefs_gate" … continuing`，且 `Gate records: 3 saved, 0 dropped`。

```bash
./juicefs sync --db "mysql://tblgate:tpass@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-h1
```

**6. B1 MySQL 不可达（非权限问题）→ auto 降级 + NOT active 告警**
预期：exit=0，关键行 `Two-layer gate was NOT active`。

```bash
./juicefs sync --db "mysql://root@127.0.0.1:3399" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-b1
```

**7. B2 账号对 `juicefs_gate` 完全无权限（建不了也用不了）→ 直接报错退出**
预期：exit=1，关键行 `lacks the privileges needed to create or write the gate database/table`。

```bash
./juicefs sync --db "mysql://gatelow:lowpass@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-b2
```

**8. C 负向对照：gate 启用但一条没写 → `wrote no records`**
预期：exit=0，关键行 `wrote no records while 3 object`（用 `./juicefs-negctl`）。

```bash
./juicefs-negctl sync --db "mysql://root@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-c
```

**9. D 账号能建库建表、但不能 INSERT/UPDATE → 启动期写探测直接报错**
预期：exit=1，关键行 `write probe on gate table`；不应出现 `Gate records: 0 saved`。

```bash
./juicefs sync --db "mysql://gatewrite:writepass@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-d
```

**10. H4 表级授权：能建表能读、不能 INSERT → 启动期写探测直接报错**
预期：exit=1，关键行 `write probe on gate table`。

```bash
./juicefs sync --db "mysql://tblread:rpass@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-h4
```

**11. H5 表级授权：有 DML、没有 CREATE（表已存在）→ 建表阶段直接报错**
预期：exit=1，关键行 `CREATE command denied`。

```bash
./juicefs sync --db "mysql://tblnoc:npass@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-h5
```

**12. E1 `--gate on` 正常启用**
预期：exit=0，关键行 `Two-layer gate enabled with table`。

```bash
./juicefs sync --gate on --db "mysql://root@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-e1
```

**13. E2 `--gate on` + MySQL 不可达 → 必须失败**
预期：exit=1，关键行 `gate=on: failed to init gate service`。

```bash
./juicefs sync --gate on --db "mysql://root@127.0.0.1:3399" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-efail
```

**14. E3 `--gate on` + 账号用不了 `juicefs_gate` → 必须失败（权限报错优先）**
预期：exit=1，关键行 `lacks the privileges needed to create or write the gate database/table`。

```bash
./juicefs sync --gate on --db "mysql://gatelow:lowpass@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-efail
```

**15. E4 `--gate on` 但没给 `--db` → 必须失败**
预期：exit=1，关键行 `gate=on requires --db`。

```bash
./juicefs sync --gate on minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-efail
```

**16. E5 `--gate on` + `--scan` → 必须失败**
预期：exit=1，关键行 `gate=on is not supported`。

```bash
./juicefs sync --gate on --scan --db "mysql://root@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-efail
```

**17. E6 `--gate off` → 不建 gate 表、无 NOT active**
预期：exit=0，关键行 `Two-layer gate disabled by --gate=off`。

```bash
./juicefs sync --gate off --db "mysql://root@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-e6
```

**18. E7 传已删除的 `--gate-table` → unknown flag 直接报错**
预期：exit=1，关键行 `flag provided but not defined: -gate-table`（该参数已彻底移除，不是 no-op）。

```bash
./juicefs sync --gate off --gate-table oldgate --db "mysql://root@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-e7
```

**19. E8 `--gate bogus` → 必须失败**
预期：exit=1，关键行 `invalid --gate "bogus"`。

```bash
./juicefs sync --gate bogus --db "mysql://root@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-efail
```

**20. E9 不传 `--gate`（=auto），第 12 条同桶第 2 轮 → 全跳过**
预期：exit=0，关键行 `skipped: 3 … copied: 0`。

```bash
./juicefs sync --db "mysql://root@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-e1
```

**21. G1 账号完全没有权限（明细库也建不了也用不了）→ 直接报错退出**
预期：exit=1，关键行 `lacks the privileges needed to create the sync databases/tables`。

```bash
./juicefs sync --db "mysql://nopriv:nopass@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-g1
```

**22. smoke1 `--gate on` + MySQL 不可达 → exit=1**
预期：exit=1，关键行 `gate=on: failed to init gate service`。

```bash
./juicefs sync --gate on --db "mysql://root@127.0.0.1:3399" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-efail
```

**23. smoke2 `--gate off` → 正常复制**
预期：exit=0，关键行 `Two-layer gate disabled by --gate=off`。

```bash
./juicefs sync --gate off --db "mysql://root@127.0.0.1:3310" minio://minioadmin:minioadmin@127.0.0.1:9100/g-src minio://minioadmin:minioadmin@127.0.0.1:9200/rf-gv1-smoke2
```

### 汇总

| # | 场景 | 预期 exit | 关键行 |
|---|---|---|---|
| 1 | H2 库不存在 | 1 | `cannot create database juicefs_gate` |
| 2 | F1 自动建库 | 0 | `Gate records: 3 saved, 0 dropped` |
| 3 | F2 DSN 库名不存在 | 0 | `Gate records: 3 saved, 0 dropped` |
| 4 | A2 第 2 轮 | 0 | `skipped: 3 … copied: 0` |
| 5 | **H1 无建库权限 + 库存在** | **0** | `not allowed to create database "juicefs_gate" … continuing` |
| 6 | B1 MySQL 不可达 | 0 | `Two-layer gate was NOT active` |
| 7 | B2 无 gate 权限 | 1 | `lacks the privileges needed to create or write …` |
| 8 | C 负向对照 | 0 | `wrote no records while 3 object` |
| 9 | D 无写权限（库级） | 1 | `write probe on gate table` |
| 10 | H4 无写权限（表级） | 1 | `write probe on gate table` |
| 11 | H5 无建表权限 | 1 | `CREATE command denied` |
| 12 | E1 `--gate on` | 0 | `Two-layer gate enabled with table` |
| 13 | E2 `--gate on` + 不可达 | 1 | `gate=on: failed to init gate service` |
| 14 | E3 `--gate on` + 无权限 | 1 | `lacks the privileges …` |
| 15 | E4 `--gate on` 无 `--db` | 1 | `gate=on requires --db` |
| 16 | E5 `--gate on` + `--scan` | 1 | `gate=on is not supported` |
| 17 | E6 `--gate off` | 0 | `Two-layer gate disabled by --gate=off` |
| 18 | E7 传已删除的 `--gate-table` | 1 | `flag provided but not defined: -gate-table` |
| 19 | E8 `--gate bogus` | 1 | `invalid --gate "bogus"` |
| 20 | E9 auto 第 2 轮 | 0 | `skipped: 3 … copied: 0` |
| 21 | G1 明细侧无权限 | 1 | `lacks the privileges needed to create the sync databases/tables` |
| 22 | smoke1 | 1 | `gate=on: failed to init gate service` |
| 23 | smoke2 | 0 | `Two-layer gate disabled by --gate=off` |

### 跑完核对

```bash
mysql -h 127.0.0.1 -P 3310 -u root -e "SHOW DATABASES LIKE 'juicefs_gate';"
mysql -h 127.0.0.1 -P 3310 -u root -N -B juicefs_gate -e "SHOW TABLES;"
```

预期：

- `$T_H1`（第 5 条）= 3 行；`$T_H5`（中间准备建的，第 11 条建表被拒没动它）= 3 行。
- 三张 `sync_records_v2_*` 各 3 行（f1 / f2 / e1）。
- 另两张 `sync_records_v2_*` 各 0 行（c 负向对照、d 写探测失败），`$T_H4` 0 行。
- `$T_H2` 根本没建出来（第 1 条在库不存在时就退出了）。
- 失败路径的目标桶保持空：`rf-gv1-h2 / b2 / d / h4 / h5 / g1 / efail`。

### 备注

- 明细侧（`sync_jobs` / `juicefs_sync`）的「无建库权限但库已存在 → 继续」这条分支，在 stock MySQL 上
  **无法用授权复现**：明细表名 `objects_<jobid>` 带时间戳不可预测，必须给库级 `CREATE`，
  而库级 `CREATE` 同时就允许 `CREATE DATABASE`。该分支与 gate 侧走的是同一个 `ensureDatabase()`，
  由 `pkg/sync/db/privilege_test.go` 覆盖决策逻辑（含负向对照：拆掉探测/兜底后断言会变红）。
- 迁移影响：升级到本语义后，旧 gate 记录（存在 `--db` 那个库里）不再被使用，
  第一轮会全量走目标端 Head，结果正确只是慢。

## 第二层 gate 跳过的源目分叉告警与验证

### 语义

第二层 gate 跳过（`dst.mtime >= src.mtime`）是**设计意图**：迁移期间应用已经切到目标端并改写了对象，
必须保护目标端的新数据。但「跳过」里藏着一类需要人知道的情况——**目标端大小与源不一致，
即源目内容已经分叉**。这件事以前只写进 gate 表的 `diff` 列，运行时一条日志都不打，
`nohup` 后台跑完只看到 `skipped: N`，看不出里面有几个分叉对象。

现在收尾固定打印（数量 > 0 时，两行 WARNING）：

```
<WARNING>: 2 object(s) were skipped by the second-layer gate with a destination size that
differs from the source (the destination was modified after the last sync and is protected by
the gate). Query the gate table for diff=1 to review them, or re-run with --force-update to
overwrite the destination with the source.
<WARNING>: First 2 of them (key, src/dst size): [d1.txt (src 150 B, dst 200 B) d2.txt (src 150 B, dst 200 B)]
```

- 汇总行里的**数量是全量**，不受样本上限影响——这是 nohup 场景下最关键的一行。
- 样本行最多前 20 个（`gateDiffSampleLimit`），避免几万对象刷屏；完整清单查 gate 表 `diff=1`。
- 判定与 `gate.RecordSkip` 的 `diff` 列**完全一致**：`targetSize != 0 && obj.Size() != targetSize`。
  大小一致的对象被跳过**不算**分叉：不计数、不进样本。
- **逐对象不打日志**，只留收尾汇总——否则大对象量会把真正重要的行淹没。
- 计数器在每次 `Sync()` 开头重置（原子计数 + 互斥锁保护样本），同进程多次运行不会串味。

### 什么时候会命中

三个条件同时成立，缺一不可：

1. **第一层放行到第二层**——源 mtime 必须与 gate 记录不同（变新或变旧）。`status=success`
   且源 mtime 未变会被第一层直接 `GateSkip`（零目标端 API 调用），根本到不了第二层；
2. **第二层实时 Head 成功且判跳过**——`Head` 返回目标端 mtime ≥ 源 mtime；
3. **分叉**——`dst.size != src.size`（且 dst size 不为 0）。

所以「迁移完跑增量、目标端被应用改写」这种最常见场景会命中；「源端没动过」的对象不会命中
（第一层就拦掉了）。这也意味着**分叉告警只覆盖本轮真正进了第二层的对象**，
不是对全量历史分叉的盘点——要盘点就查 gate 表 `diff=1`。
如果第二层对目标端的 Head 失败，该对象按 `failed` 处理并拒绝覆盖，不计入分叉告警。

### 验证环境

与 [gate 权限语义与验证](#gate-权限语义与验证) 同一套自建实例，**不碰用户已有的 3307 / 9000**：

| 角色 | 地址 | 说明 |
|------|------|------|
| 源端 MinIO | `127.0.0.1:9100` | mc alias `src` |
| 目标端 MinIO | `127.0.0.1:9200` | mc alias `dst` |
| MySQL | `127.0.0.1:3310` | root |

### 前置准备

```bash
mc alias set src http://127.0.0.1:9100 minioadmin minioadmin
mc alias set dst http://127.0.0.1:9200 minioadmin minioadmin
mc mb src/d10-src
mc mb dst/d10-dst

mkdir -p /tmp/d10
head -c 100 /dev/urandom > /tmp/d10/s100
head -c 150 /dev/urandom > /tmp/d10/s150
head -c 200 /dev/urandom > /tmp/d10/s200

mc cp /tmp/d10/s100 src/d10-src/d1.txt
mc cp /tmp/d10/s100 src/d10-src/d2.txt
mc cp /tmp/d10/s100 src/d10-src/d3.txt
```

本轮对应的 gate 表名（与 `ResolveGateTableName` 一致，可提前算出来）：

```bash
printf '%s' "minio://127.0.0.1:9100/d10-src/|minio://127.0.0.1:9200/d10-dst/" | md5 -q | cut -c1-8
```

### 逐条命令与预期

**第 1 次 sync —— 建立 gate 记录（三个对象都成功）**

```bash
./juicefs sync --db mysql://root@127.0.0.1:3310 minio://minioadmin:minioadmin@127.0.0.1:9100/d10-src minio://minioadmin:minioadmin@127.0.0.1:9200/d10-dst
```

预期：`Found: 3, excluded: 0 (0 B), skipped: 0 (0 B), copied: 3 (300 B), extra: 0 (0 B), failed: 0`
与 `Gate records: 3 saved, 0 dropped`；目标桶出现 3 个对象。

**制造分叉 —— 必须先改源端、再改目标端，中间留出 mtime 差**

```bash
sleep 3
mc cp /tmp/d10/s150 src/d10-src/d1.txt
mc cp /tmp/d10/s150 src/d10-src/d2.txt
mc cp /tmp/d10/s100 src/d10-src/d3.txt
sleep 3
mc cp /tmp/d10/s200 dst/d10-dst/d1.txt
mc cp /tmp/d10/s200 dst/d10-dst/d2.txt
mc cp /tmp/d10/s100 dst/d10-dst/d3.txt
```

预期：`d1/d2` 源 150 B、目标 200 B（分叉）；`d3` 两侧都是 100 B（**只刷新 mtime，不分叉**，
用来证明「大小一致不误报」）。顺序不能反：先改源端是为了让第一层放行到第二层，
后改目标端是为了让 `dst.mtime >= src.mtime` 成立。

**第 2 次 sync —— nohup 后台跑（复现真实用法）**

```bash
nohup ./juicefs sync --db mysql://root@127.0.0.1:3310 minio://minioadmin:minioadmin@127.0.0.1:9100/d10-src minio://minioadmin:minioadmin@127.0.0.1:9200/d10-dst > /tmp/d10/nohup.log 2>&1 &
```

预期退出码 0，日志里：

- `Found: 3, ... skipped: 3 (350 B), copied: 0 (0 B) ...` —— 三个都被第二层跳过，**一个都没被覆盖**；
- 一条 `2 object(s) were skipped by the second-layer gate with a destination size that differs from the source …`；
- 一条 `First 2 of them (key, src/dst size): [d1.txt (src 150 B, dst 200 B) d2.txt (src 150 B, dst 200 B)]`；
- 样本里**没有** `d3.txt`。

### 跑完核对

```bash
grep "second-layer gate" /tmp/d10/nohup.log
grep "First .* of them" /tmp/d10/nohup.log
mysql -h 127.0.0.1 -P 3310 -u root -e "SELECT \`key\`, status, source_size, target_size, diff FROM juicefs_gate.sync_records_v2_<hash> ORDER BY \`key\`;"
mc stat dst/d10-dst/d1.txt
mc stat dst/d10-dst/d2.txt
```

预期：

- gate 表三行：`d1.txt skipped 150 200 1`、`d2.txt skipped 150 200 1`、`d3.txt skipped 100 100 0`；
  `SELECT COUNT(*) ... WHERE diff=1` = **2**。
- `mc stat` 显示目标端 `d1.txt` / `d2.txt` 仍是 **200 B** —— 跳过是设计意图，源端没有覆盖目标端。
- `diff=1` 的行数与日志汇总里的数量必须一致（都是 2）。

### 单测

`pkg/sync/gate_diff_skip_test.go` 三个用例（`go test ./pkg/sync/ -run 'TestSecondGateDiffSkipIsCounted|TestSecondGateSkipWithoutSizeDiffIsNotCounted|TestRecordGateDiffSkipSampleCap'`）：

- `TestSecondGateDiffSkipIsCounted` —— 接线测试，真跑 `Sync()`：断言计数 = 1、样本含 key 与两侧 size、
  目标端未被覆盖、gate 表 `status=skipped` 且 `diff=true`；
- `TestSecondGateSkipWithoutSizeDiffIsNotCounted` —— 大小一致不误报；
- `TestRecordGateDiffSkipSampleCap` —— 计数不被样本上限截断、样本封顶 20。

## 源端保留 mtime 覆盖的检测（src_updated）与验证

### 语义

第一层 gate 以前**只比 mtime**：源端 mtime 没有比 gate 记录更新就直接 `GateSkip`——连目标端 Head 都不发。
源端内容被**保留 mtime 的方式**覆盖过时（`cp -p` / `rsync -t` / `touch -r` / tar 解压 / 原地改写），
这条路径会**静默漏同步**：目标端还是旧副本，运行时一条日志都不打。

现在第一层把 `size` 也纳入判定（`size` 来自同一个 listing，**不增加任何 API 调用**）：

| 源 mtime | 源 size | 判定 | 处置 |
|---|---|---|---|
| 变了 | — | `GateNeedSecondGate` | 放行第二层（不变） |
| 未变 | 未变（记录 `status=success`） | `GateSkip` | 快速跳过（不变） |
| 未变 | 未变（记录 `status=src_updated`） | `GateSrcUpdated` | 仍告警，直到成功同步才清除 |
| 未变 | **变了** | `GateSrcUpdated` | **不复制**，记录 + 告警 + 退出码非 0 |

**为什么不自动覆盖**：目标端可能已被应用改写，自动覆盖一旦判错就是静默毁数据。
只报不改，把决定权交给应用。

### 三类信号对照

| 信号 | 触发条件 | 落库 | 退出码 |
|---|---|---|---|
| `src_updated` | 源 mtime 未变但 size 变了（第一层） | gate 表 `status='src_updated'` + 明细表 | **非 0** |
| `dst_missing` | gate 说同步过，但目标端对象已不存在 | 明细表 `status='dst_missing'` | **非 0** |
| 分叉（`diff=1`） | 第二层跳过且目标端大小 ≠ 源大小 | gate 表 `status='skipped'` + `diff=1` | 0 |

`src_updated` 与 `dst_missing` 一样**绕过 `--db-record-status` 白名单**（默认只留 `copied,failed`）——
这两个状态恰恰是用户最需要能查出来的。

### 关键设计：信号持续到问题被解决

`src_updated` 记录**故意保持上次成功同步的 `source_mtime` / `source_size`**，不更新成当前源端状态。
这条记录表达的是「上次成功同步的是 M0/S0，而源端现在已经是 S1」——只要没人补同步，这个事实就一直成立。

若改写成当前值，下一轮第一层会看到「mtime 未变 + size 也未变」直接 `GateSkip`，
这批 key 就被**静默遗忘**：用户被告知过一次、没来得及处理，之后再也看不见。
即使源端 size 又回到旧 baseline，只要状态仍是 `src_updated`，`firstGate` 也继续返回
`GateSrcUpdated`，不会静默变回 `GateSkip`；只有真正同步成功写入 `success`（或用户确认后
用 `--force-update` 补同步）才会清除告警。

举个具体例子：上次成功同步的 baseline 是 `source_mtime=M0`、`source_size=100`。之后源文件被
保留 mtime 地改到 120 字节：本轮判 `GateSrcUpdated`，不复制，记录仍是 `(M0, 100, src_updated)`。
再之后即使源文件又变回 100 字节、mtime 仍为 `M0`，下一轮也不会因为“mtime+size 都没变”而
`GateSkip`——仍判 `GateSrcUpdated`（**零第二层 Head、不复制、退出码非 0**）。size 回到旧值
并不能证明内容等于上次成功同步的副本；只有真正成功复制并 `RecordSuccess`（例如源 mtime
后续变化后第二层判定需要复制，或确认后 `--files-from <清单> --force-update` 补同步）才会清除。

新观测到的源端大小写进 `error_msg`（唯一的自由文本列，不引入 schema 变更）：

```
source size changed 6 -> 23 bytes while mtime stayed 2026-12-10T08:42:55Z; destination holds the old content and was NOT overwritten
```

同样地，`src_updated` 状态在 `firstGate` 里**必须**和 `success` 一样继续走 mtime+size 比对，
不能当成「`!= success` 就放行第二层」——否则第一层快速路径对这些对象永久失效（每轮运行都发一次
目标端 Head），而且第二层的 `RecordSkip` 会把状态改写成 `skipped`，`src_updated` 的语义就丢了。

### 已知盲区：mtime 与 size 都未变

mtime 和 size 都一致时，**listing 层面没有任何信号能区分内容变没变**（同长度原地改写就查不出来）。
这一格**不做逐条上报**——第一层跳过的对象就是全部已同步对象，全量列 key 等于没报（信号稀释到 100%）。

收尾固定打印一行 INFO，让用户知道快速路径跳过了多少、内容一致性本次未验证：

```
<INFO>: 2 object(s) were skipped by the first-layer gate (source mtime and size both unchanged
since the last successful sync). Their content consistency was NOT verified in this run: an
in-place rewrite that keeps both mtime and size is invisible at listing level. Use --check-all
if you need content verification.
```

**这个盲区只对文件系统族源端成立**。对象存储族（S3 / MinIO / OSS / COS …）覆盖写**必然**刷新
`LastModified`，没有 API 能设回去，所以「mtime 一致 ⟹ 内容没变」。已核实：实现 `MtimeChanger`
（可设 mtime）的后端只有 `file` / `cifs` / `nfs` / `gluster` / `hdfs` / `sftp` / `prefix`，
全是文件系统族；40 个后端里的对象存储族一个都没有。要做内容校验用 `--check-all`
（它会自动关闭本轮两层 gate，不会出现“校验被 GateSkip 跳过”的情况）。

### 查询与补同步

gate 表是**当前状态**（每 key 一行、跨运行持久），明细表是**本次快照**（每次 job 一张表）。
查「现在有哪些对象源端已更新」用 gate 表：

```sql
SELECT `key`, source_size, error_msg, updated_at
FROM juicefs_gate.sync_records_v2_<md5(src|dst)[:8]>
WHERE status = 'src_updated';
```

确认目标端确实是旧副本后，导出清单并补同步（`--files-from` 会经过 gate，加 `--force-update`
后两层都直接放行）：

```bash
mysql -N -h 127.0.0.1 -P 3310 -u root \
  -e "SELECT \`key\` FROM juicefs_gate.sync_records_v2_<md5(src|dst)[:8]> WHERE status='src_updated'" > resync.txt
juicefs sync --gate=on --db "mysql://root@127.0.0.1:3310" \
  --db-record-status copied,skipped,failed \
  --files-from resync.txt --force-update SRC DST
```

补同步成功后 gate 记录回到 `status='success'`，下一轮不再告警、退出码回到 0。

### 验证环境

用 `file://` 源——**MinIO / S3 复现不了这个场景**（覆盖写必然刷新 `LastModified`）。
MySQL 用自建实例，**不碰用户已有的 3307 / 9000**：

| 角色 | 地址 | 说明 |
|------|------|------|
| 源 / 目标 | `file:///tmp/su-demo/src/` → `file:///tmp/su-demo/dst/` | 本地目录 |
| MySQL | `127.0.0.1:3310` | root；gate 库 `juicefs_gate`，明细库 `juicefs_sync` |

> `--db` DSN 里的库名对 gate 库（恒为 `juicefs_gate`）和明细库（恒为 `juicefs_sync`）都不生效，
> 库由程序自建。

### 前置准备

```bash
DEMO=/tmp/su-demo
mkdir -p "${DEMO}/src" "${DEMO}/dst"
printf 'alpha\n' > "${DEMO}/src/a.txt"
printf 'bravo\n' > "${DEMO}/src/b.txt"
```

### 逐条命令与预期

```bash
# 1. 建立 gate 基线（a.txt / b.txt 都记 success）
./juicefs sync --db "mysql://root@127.0.0.1:3310" "file://${DEMO}/src/" "file://${DEMO}/dst/"
# 预期：exit=0；日志 "Two-layer gate enabled with table: sync_records_v2_xxxxxxxx"、
#       "copied: 2"、"Gate records: 2 saved, 0 dropped"

# 2. 源端 a.txt 改内容但保留 mtime（size 6 → 23，mtime 不变）
cp -p "${DEMO}/src/a.txt" "${DEMO}/a.orig"
printf 'alpha-extended-content\n' > "${DEMO}/src/a.txt"
touch -r "${DEMO}/a.orig" "${DEMO}/src/a.txt"
stat -f "a.txt size=%z mtime=%m" "${DEMO}/src/a.txt"
# 预期：size=23，mtime 与步骤 1 之后一致（没变）

# 3. 再跑一次 —— 应检测到 src_updated，且不覆盖目标端
./juicefs sync --db "mysql://root@127.0.0.1:3310" "file://${DEMO}/src/" "file://${DEMO}/dst/"
# 预期：exit=1（退出码非 0）；汇总行带 "src-updated: 1"；
#       WARNING "1 object(s) changed on the source WITHOUT an mtime change ..."；
#       WARNING "First 1 of them (key, src size then -> now): [a.txt (src 6 B -> 23 B)]"；
#       INFO "1 object(s) were skipped by the first-layer gate ..."（b.txt 走快速路径）

# 4. 确认目标端没有被覆盖
cat "${DEMO}/dst/a.txt"
# 预期：仍是 "alpha"（6 B），不是 "alpha-extended-content"

# 5. 确认落库（gate 表保持上次成功同步的 size）
mysql -h 127.0.0.1 -P 3310 -u root \
  -e "SELECT \`key\`, source_size, diff, status, error_msg FROM juicefs_gate.sync_records_v2_xxxxxxxx"
# 预期：a.txt → source_size=6（**保持旧值**）、diff=1、status='src_updated'、
#       error_msg 含 "6 -> 23"；b.txt → source_size=6、status='success'

# 6. 确认明细表绕过白名单（默认只留 copied/failed）
mysql -h 127.0.0.1 -P 3310 -u root \
  -e "SELECT source_key, size, status FROM juicefs_sync.objects_<job_id>"
# 预期：一行 a.txt / size=23 / status='src_updated'

# 7. 确认 job 记 failed
mysql -h 127.0.0.1 -P 3310 -u root \
  -e "SELECT id, status FROM sync_jobs.sync_jobs ORDER BY start_time DESC LIMIT 1"
# 预期：status='failed'

# 8. 导出清单并补同步
mysql -N -h 127.0.0.1 -P 3310 -u root \
  -e "SELECT \`key\` FROM juicefs_gate.sync_records_v2_xxxxxxxx WHERE status='src_updated'" > "${DEMO}/resync.txt"
./juicefs sync --db "mysql://root@127.0.0.1:3310" --files-from "${DEMO}/resync.txt" \
  --force-update "file://${DEMO}/src/" "file://${DEMO}/dst/"
# 预期：exit=0；"copied: 1 (23 B)"；目标端 a.txt 变成 "alpha-extended-content"

# 9. 再跑一次 —— 告警应已消除
./juicefs sync --db "mysql://root@127.0.0.1:3310" "file://${DEMO}/src/" "file://${DEMO}/dst/"
# 预期：exit=0；无 src-updated；gate 表 a.txt 回到 status='success'、source_size=23
```

### 跑完核对

- 步骤 3 的 **exit 必须是 1** —— 退出码是 `nohup` / 编排系统唯一可靠的信号。
- 步骤 4 目标端**必须**保持旧内容：自动覆盖会毁掉应用写进目标端的数据。
- 步骤 5 的 `source_size` **必须保持 6**（上次成功同步的值）。若被改写成 23，
  下一轮第一层会判 `GateSkip`，这批 key 就被静默遗忘了。
- 步骤 8 之后 gate 记录回到 `success`，步骤 9 干净退出——闭环成立。

### 单测

`pkg/sync/gate_src_updated_test.go` 五个用例（`go test ./pkg/sync/ -run SrcUpdated`）：

- `TestGateSrcUpdatedIsRecordedNotCopied` —— 接线测试，真跑 `Sync()`：断言目标端**未**被覆盖、
  计数 = 1、明细表有 `src_updated`、gate 记录保持旧 `source_size`、
  且**把这条记录喂回 `firstGate` 仍然判 `GateSrcUpdated`**（信号持续性）；
- `TestRecordSrcUpdatedKeepsLastSyncedState` —— 字段语义：保持上次同步的 mtime/size；
- `TestRecordSrcUpdatedNilSafe` —— nil buffer / nil record 不 panic；
- `TestGateSrcUpdatedPersistsWhenSizeReverted` —— 源 size 回到旧 baseline 后仍持续
  告警/非零退出，gate 记录保持 `src_updated`；
- `TestGateSrcUpdatedSamplesAreCapped` —— 计数不被样本上限截断、样本封顶 20。

`gate_test.go` 的 `TestFirstGate` 另覆盖判定分支（size 变了 / `src_updated` 状态持续 /
size 变回去仍持续 / mtime 变新或变旧）。

## checkpoint、信号与失败控制

- **断点续传**（`--enable-checkpoint`）：`CheckpointManager` 把每个 prefix 的
  `LastListedKey`、pending/failed keys、multipart 上传状态、delay-delete 列表，以及
  尚未解决的 `src_updated` / `dst_missing` key 存成 JSON。
  默认写入**目标端**对象存储（`.juicefs-sync-checkpoint.<md5>.json`，正常完成后删除）；
  单机迁移建议加 `--checkpoint-file /path/to/dir` 改存本地（原子写：临时文件 + rename），
  换机续跑则必须用目标端存储。续跑时不会跳过上一轮这些未解决 key，而是重新走 gate 判定；
  仍存在会继续告警、非零退出并保留 checkpoint，解决后自动从集合消失。
  配置哈希 / `ValidateConfig` 会检查 `--preserve-meta`、`--transform-meta`、
  `--delete-src-after`、`--inplace`、`--storage-class` 以及 `--files-from` 内容摘要；配置或列表内容变了
  就换 checkpoint 并从头开始。旧/损坏 checkpoint 若缺少配置快照，会判定不兼容并安全重置，不会 panic。
- **`--dry` 与 checkpoint**：`--dry --enable-checkpoint` 会忽略断点，**不读取、不写入、
  不删除**已有 checkpoint（包括 `--checkpoint-force-reset` 也不会删）。
- **`--checkpoint-interval`（默认 10s）**：每隔该时长把当前进度快照**覆盖保存**一次，
  信号到达时也会立即保存一次。间隔越大，保存开销（目标端 PUT 或本地磁盘写）越小，
  但中断时最多丢失最近一个间隔的进度；40 亿级同步建议 30s~60s。
- **checkpoint 文件大小与对象总数无关**：只记录在途任务（≈ tasks 缓冲 + 线程数）、
  失败对象、未解决告警 key、分片上传状态和延迟删除列表，稳态通常几 MB；只有失败对象大量累积
  （`--max-failure` 不限时）或同时在传的超大文件很多时才会到几十 MB。
- checkpoint 保存前对 `PrefixState`、`UnresolvedKeys`、multipart uploads、delay-delete 列表做深拷贝快照，
  避免与 producer/worker 并发读写竞争。
- **信号处理**：只要本轮持有 checkpoint / DB / gate / CSV 任一状态，SIGINT/SIGTERM
  都会执行收尾（保存 checkpoint（若启用）、flush `syncDbService`/`gateBuf`/CSV、
  标记 job failed（`EndJob`）），并以 `128+信号值` 退出码退出（SIGINT→130，SIGTERM→143），
  便于外层脚本/编排系统识别「被中断」；不再要求必须开启 checkpoint。
- **独立模式与审计收尾**：`--scan` / `--scan-single` / `--flatten` 的 listing/校验错误
  也会关闭并结束 job（记 `failed`，`scan-single` 启动时正确写 `running`）；
  AsyncDbService 若在写入重试后丢弃明细记录，`Close()` 返回错误，job 记 `failed` 且退出码非 0。
- **普通同步/worker 的最终 `EndJob` 错误不再被忽略**：普通同步返回 `end db job` 错误、退出码非 0
  并保留 checkpoint；worker 返回 `worker end db job` 错误，避免对象复制完成但审计收尾失败仍被当成成功。
- **`--db` 与 `--worker` / `--manager` 互斥**：多进程会各自生成 job/明细表且无法汇总，
  现在启动时直接报错，而不是写出多个互相矛盾的 job。
- **失败控制**：`--max-failure` 达到阈值执行收尾并退出；普通失败写 DB/gate 失败记录，
  供下一次增量重试；`--limit` 使用原子计数，多 producer/worker 并发下不会超扣。
  `--max-failure` 走 `os.Exit(1)`，**defer 不会执行**，所以收尾里会显式刷一次 gate buffer
  并打印 `Gate records: N saved, M dropped`——否则最后 ≤500 条 gate 记录会静默丢失，
  收尾的可观测性一行都不会打。
- **gate buffer 关闭后仍在投递的记录计入 `dropped`**：这是防御性语义（如信号收尾路径
  `handleSignal` 先 `gateBuf.Close()` 后 `os.Exit`，或外部并发关闭场景）。关闭后
  `RecordSuccess/RecordFailure` 的记录被丢弃时必须计入 `dropped`，否则收尾会低报真实丢失量，
  「saved==0 && dropped==0 && copied>0」那条不变量告警也会被漏掉。普通 abort 路径现在
  `close(tasks)` + `wg.Wait()` 等 worker 退出后再做 DB/job 收尾，不再依赖该兜底。
- 同步结束存在失败或 lost 对象（已扫描但未被处理）时，job 标记为 `failed`，
  退出码非零并保留 checkpoint 供下次续传。

## 使用建议

- **迁移期应用可能切写到目标端**：开启 `--db`，依赖第二层 gate 的
  `dst.mtime >= src.mtime` 保护目标端新数据。
- **需要强制以源为准覆盖目标**：使用 `--force-update`，或清理对应 gate 表后重跑。
- **只想盘点单个桶**：用 `--scan-single`；**想做源目对比审计**：用 `--scan`。
- **跨多次增量同步共享 gate 状态**：不需要任何额外参数——同一对 src/dst 的表名是固定的。
  注意 gate 依赖 `--db`，而 `--db` 当前不能与 `--worker`/`--manager` 同用，因此暂不支持多 worker + gate。
- **源端可能被保留 mtime 的方式覆盖**（`cp -p` / `rsync -t` / `touch -r` / tar 解压）：跑完看到
  `src-updated: N` 且退出码非 0 时，先查 gate 表 `status='src_updated'` 拿到 key 清单，
  **确认目标端确实是旧副本**（而不是应用已经写进去的新数据）后，再用
  `--files-from <清单> --force-update` 补。不要直接全量 `--force-update`——那会覆盖应用写进目标端的数据。
- **大对象 server-side copy**：`doCopyRange` 会按 range 内 part 并发上传，生产上建议
  结合 `--threads`、带宽限制和对象存储限流观察压力。

## 与上游 JuiceFS 的差异

本 fork 在 94f8fc9（`juicefs sync: preserve Content-Type and user-defined metadata`）基础上持续增强：

- **MySQL 结果记录**：`--db` / `--db-record-status`，三组独立 job 数据库
  （`sync_jobs`、`scan_jobs`、`single_scan_jobs`），每 job 独立明细表。
- **两层 gate**：`--gate`（auto/on/off 三态），DB 快速门卫 + 目标端实时门卫，
  增量同步大幅减少 Head 调用；gate 库 `juicefs_gate` 与表 `sync_records_v2_<hash>` 均由程序自建，
  表名由 src/dst 自动决定（不可指定）。
- **`--scan` 零 Head 对比**：双 List 归并，不再逐对象 Head。
- **`--scan-single`**：单桶盘点，仅 ListObjects。
- 其他：`--preserve-meta`、`--style`、加密算法完善、`--db-record-status` 状态过滤、
  老 MySQL 兼容表结构、panic-free 的 AsyncDbService 关闭等。

上游 JuiceFS 完整产品文档见 <https://juicefs.com/docs/zh/community/introduction>；
上游 sync 教程中的 jfs:// 等特性在本 fork 不适用，一切以本 README 与代码为准。

## 已知限制

- `encrypted.Get()` 将整个密文加载到内存后再解密。
- 全局计数器/状态使用包级别变量（同一进程内**不支持并发** `Sync()` 调用；顺序多次调用
  已在 `Sync()` 入口统一重置进度条 / limiter / 延迟删除列表 / CSV 状态）。
- gate 表不会自动清理；以 gate 表为事实来源意味着目标端被外部删除后增量同步**不会自动补复制**
  ——只记 `dst_missing` 并告警，需要用户确认后用 `--force-update` 或重建 gate 表。
  注意此时 job 记 `failed`、退出码非 0：目标端被删掉对象属于「这次运行没同步到位」，
  按退出码判断的流水线会看到失败，需要人工确认是业务主动删除还是意外。
- 受限 DB 账号（没有建库权限）只在 `juicefs_gate` 库已存在且账号能访问时才能跑；
  库一旦被删掉就必须先手工建库或补授权，程序不会替它建（会直接报错）。
- 被第二层 gate 跳过的对象（status=skipped）在后续增量中每轮都会重新走第二层裁决
  并重写 gate 记录（当前设计如此；`--ignore-existing` 模式不经过 gate，不受此影响）。
- **mtime 与 size 都未变时无法发现内容变化**：同长度的原地改写（改了内容但大小和 mtime 都没动）
  在 listing 层面没有任何信号，第一层会直接跳过、不发任何目标端 API 调用。
  收尾会打印快速路径跳过的对象数提醒，但**不会逐条列出**（那等于列出全部已同步对象）。
  需要内容校验时用 `--check-all`（自动关闭本轮两层 gate）。
  该盲区只对文件系统族源端成立（`file` / `cifs` / `nfs` / `gluster` / `hdfs` / `sftp`）；
  对象存储族覆盖写必然刷新 `LastModified`，「mtime 一致 ⟹ 内容没变」。

## 编译与测试

```bash
make juicefs           # release 构建（-s -w，注入 git revision）
make juicefs.lite      # 最小编译（不含 S3/OSS/HDFS 等）
make juicefs.linux     # 交叉编译 Linux（macOS 上）
make -B juicefs        # 强制重建（改了源码但二进制时间戳更新时 make 会认为 up-to-date）

go test ./pkg/sync/... -count=1     # sync / gate / db 单测（日常回归用这个）
make test.pkg          # 全 pkg 测试（带 gluster tag，12 分钟超时）
make test.cmd          # CLI 集成测试（需要 sudo + MinIO 凭证）
```

### 版本号

`juicefs --version` 输出 `1.3.0+<revisionDate>.<revision>`：

- `make juicefs` 通过 `-ldflags -X pkg/version.revision / revisionDate` 注入 **git HEAD** 的短哈希与提交日期。
- **直接 `go build` 不会注入**，此时 revision 为 `unknown`，版本串退化成
  `1.3.0+<运行当天日期>` —— 看起来像构建日期，其实是**运行时的今天**，不要用它判断二进制新旧。
- 版本串**只反映 HEAD，不反映未提交改动**。在脏工作区上 `make juicefs`，版本串仍然是 HEAD 的
  revision，二进制内容却包含未提交改动。发布前先提交，或在包的 `BUILD_INFO.txt` 里注明。

### 打包

仓库根目录 `dist/` 下生成归档（未被 `.gitignore` 忽略）：

```bash
VER=$(./juicefs --version | awk '{print $3}')
NAME="juicefs-sync-$(printf '%s' "$VER" | sed 's/+/-/g; s/\./_/g')-$(go env GOOS)-$(go env GOARCH)"
mkdir -p "dist/$NAME"
cp juicefs README.md "dist/$NAME/"
# 另写一份 BUILD_INFO.txt 记录版本串、构建时间、git HEAD、工作区脏状态
(cd dist && tar -czf "$NAME.tar.gz" "$NAME" && shasum -a 256 "$NAME.tar.gz" > "$NAME.tar.gz.sha256")
```

包内含 `juicefs`（release 二进制）、`README.md`、`BUILD_INFO.txt`。

## 开发记录

### 历史修复摘记（2026-12 审查）

- **第二层 gate 改为真实实时 Head**：此前 `secondGate` 收到的 `dstObj` 来自目标端 List 流，
  在大桶上可能是很久以前读到的快照，应用在 listing 之后写入目标端的新内容会被误覆盖。
  现在 `produce()` 对通过第一层且非 `--force-update` 的对象调用 `headWithRetry(dst, key)`（最多 3 次），
  **无论目标端 listing 是否有同 key**，都用实时状态做第二层裁决；Head 重试后
  仍失败按 `failed` 处理并拒绝覆盖（写 failed gate 记录，退出码非 0）；Head 确认不存在且开了
  `--existing` 时跳过。单测见 `pkg/sync/gate_live_head_test.go`。
- **移除 `--delete-src` 与 `--perms`**：启用 gate 时这两个参数会经 `sendWithMarks` 被误当成
  「只删源 / 只改权限」任务——`--delete-src` 在源更新时删源不复制，`--perms` 在权限不同时
  只改权限不更新内容；GateSkip 路径又完全绕过它们。直接删除参数、`Config` 字段及对应逻辑与测试
  （`--delete-src-after`、`--delete-dst` 保留）。
  **破坏性变更**：传 `--delete-src` 或 `--perms` 会报 `flag provided but not defined` 并以非 0 退出。
  checkpoint 配置哈希保留原字段位置，使用默认配置的旧 checkpoint 文件名不变。
- **`--check-all` 不再被 gate 短路**：本轮自动关闭两层 gate（`--gate=on` 与 `--check-all`
  直接报错），走与 `--gate=off` 相同的无门卫比较/校验逻辑；`--force-update --check-all`
  也会先复制再校验，不再被 `markChecksum` 抢先跳过。
- **checkpoint 未解决告警跨续跑保留**：`src_updated` / `dst_missing` key 记入 checkpoint 的
  `unresolved_keys`；续跑时显式重跑这些 key 的 gate 判定，仍存在则继续告警/非零退出并保留
  checkpoint。`--files-from` 的精确 key 续跑只处理该 key，不再展开成字符串前缀；
  `--files-from` 的 Head/读取/Scanner 错误会计入 `failed`，目录前缀按旧语义恢复支持。
- **checkpoint 配置校验补齐与 dry 保护**：哈希/校验加入 `--preserve-meta`、`--transform-meta`、
  `--delete-src-after`、`--inplace` 与 `--files-from` 内容摘要；`--dry --enable-checkpoint`
  不再读取、写入或删除已有 checkpoint。
- **`--list-threads > 1` 修复**：层级 listing 的 List 错误通过 nil 哨兵传播并让运行失败；
  `--start`/`--end` 下自动退回单线程 listing，保证范围过滤正确。
- **`--flatten --check-change` 生效**：复制后调用 `checkChange` 校验源对象未在传输中变化
  （`--links` / `--inplace` 在 flatten 下仍忽略）。
- **审计/信号收尾补齐**：SIGINT/SIGTERM 处理不再依赖 `--enable-checkpoint`；
  `scan`/`scan-single`/`flatten` 出错时也会 Close + EndJob(failed)；AsyncDbService 丢弃明细记录时
  `Close()` 返回错误并让 job failed/退出码非 0；`--db` 与 `--worker`/`--manager` 直接互斥。
- **gate 边界语义修正**：`src_updated` 的源 size 回到旧 baseline 时仍持续告警（直到成功同步）；
  源 mtime 变旧（如备份恢复）不再当“未变”，而是进入第二层实时 Head 裁决。
- **移除 `--double-check`**：该功能的三条缺陷（`--dry` 下仍写数据、目标端 Head 失败被当成「不存在」而覆盖目标端、
  整趟失败被 `_ =` 吞掉）无法在原实现上安全修好，直接删除；`headWithRetry` 保留（flatten、主复制路径的 `getSrcMeta` 与第二层 gate 仍在用）。
  **破坏性变更**：老脚本里若还带 `--double-check`，现在会直接报 `flag provided but not defined` 并以非 0 退出。

- gate 数据独立到程序自建的 `juicefs_gate` 库：`--db` URL 里的库名对 gate 不再有任何影响，
  用户不需要预先建库建表（升级后旧 gate 记录不再被使用，第一轮全量走 Head，结果正确只是慢）。
- 新增 `--gate` 三态开关（auto/on/off），补上「gate 随 `--db` 自动启用却没有关闭方式」的缺口。
- 权限不足（MySQL 1044 / 1142）改为致命报错，不再静默降级成「没有门卫也照跑」；
  **例外**：没有建库权限但库已存在且账号能访问时继续运行并打 WARNING。
- 新增启动期**写权限探测**（事务内写哨兵再回滚）：没有 INSERT/UPDATE 权限时启动就失败，
  不再出现「复制成功、收尾才发现 gate 记录全丢」。
- `checkSchema()` 增加直接查列兜底：读不到 `information_schema` 的受限账号不再被误判成旧 schema。
- gate 收尾可观测性：`Gate records: N saved, M dropped` + dropped 告警 +
  `Two-layer gate was NOT active …` + `wrote no records …`。
- 新增 `dst_missing` 状态：目标端对象被外部删除时不自动补复制，只落库 + 收尾告警，
  由用户决定是否 `--force-update` 补回。
- 相关单测：`pkg/sync/db/privilege_test.go`、`pkg/sync/gate_mode_test.go`、
  `pkg/sync/gate_buffer_stats_test.go`、`pkg/sync/gate_dst_missing_test.go`；
  端到端验证见 [gate 权限语义与验证](#gate-权限语义与验证)。
- **第二层 gate 跳过的源目分叉告警**：目标端大小与源不一致（源目已分叉）的对象，以前只写进 gate 表的
  `diff` 列、运行时一条日志都不打，`nohup` 跑完只看到 `skipped: N`。现在收尾打印**全量数量** +
  前 20 个样本（`key (src N B, dst M B)`）；完整清单查 gate 表 `diff=1`。
  单测 `pkg/sync/gate_diff_skip_test.go`，端到端见
  [第二层 gate 跳过的源目分叉告警与验证](#第二层-gate-跳过的源目分叉告警与验证)。
- `getSrcMeta` 改用 `headWithRetry`（3 次）且不再吞错：源端 Head 重试后仍失败 → 对象记 `failed`，
  不再「静默不带元数据地复制成功」；源对象消失仍返回 `utils.ErrSkipped`，原语义不变。
- `startManager` / producer 出错不再直接 `return err`：先走 `syncExitFunc()`（job 记 failed、
  不删 checkpoint），避免 job 永久停在 running。2026-12-17 起，producer 出错返回前会排空
  listing 流并等齐子 prefix goroutine；`abortSync` 随后 `close(tasks)` + `wg.Wait()` 等 worker
  退出，既避免 panic，也消除 worker / 分发 / filter goroutine 泄漏。
- `scan` / `scan-single` / `scan-CSV` 应用与 sync 相同的过滤规则（`modeRules(config)` +
  `config.Start/End`），修掉「扫描结果里出现本该被排除的对象」；flatten 的 rules 兜底同源。
- `scanOnly` 的 CSV 去掉 `content_type` 列：带不带 `--db` 表头现在一致（5 列）。
- gate 表 `key` 列 `VARCHAR(768)` → `TEXT`（长 key 不再撞 767 字节索引上限）。
  **已存在的旧表不会被 `CREATE TABLE IF NOT EXISTS` 改动**，需手动 `DROP TABLE` 后重新运行。
- **`--dry` 与 `--db` 改为互斥**（传了就是 exit=1）：dry-run 会经 producer 侧的 `RecordSkip`
  把 gate 表的 `success` 记录改写成 `skipped`，第一层快速路径对这些对象不可恢复地失效。
- **启动期权限探测补齐**：写探测改成与生产 upsert 同形（带 `ON DUPLICATE KEY UPDATE`，
  否则漏判「有 INSERT 没 UPDATE」），并新增读探测（否则「有任意权限但没 SELECT」的账号
  会通过 `information_schema` 快速路径，第一层 100% 空转且写入也整批失败）。
  两者都是「启动打印 gate enabled → 收尾 0 saved, N dropped → 退出码 0」的隐形失败。
- **`dst_missing` 现在让 job 记 `failed`、退出码非 0**（并保留 checkpoint）：不自动补复制的设计不变，
  但「目标端被删掉 N 个对象」不能报告成一次成功的迁移。
- `--max-failure` 的 `os.Exit(1)` 路径显式刷 gate buffer 并打印 saved/dropped；
  gate buffer 关闭后的投递计入 `dropped`。
- **移除 `--fix-meta`**：该模式有两条无法在原实现上安全修好的缺陷——
  ① **判据比动作窄**：只比 Content-Type 就动手，动手时却连 user metadata 一起覆盖，
  于是「Content-Type 相同、metadata 不同」的对象永远不修（`fixed: 0`），
  「Content-Type 不同」的对象则把目标端应用自己写的 metadata 无声盖掉；
  ② **为改一个 header 全量重传数据**，而且 `src.Get(key, 0, obj.Size())` 用的是
  **listing 时刻的 size**——源端对象在 listing 之后变大时只会读到前 N 字节，
  目标端被写成一个**被截断的副本**，且写完 size 不变、后续 size 比对永远发现不了（静默损坏）。
  正确做法（服务端 self-copy + `MetadataDirective=REPLACE`）需要在 object 层新增可选接口，
  而该模式只有一个用户使用，收益不足以支撑。
  **破坏性变更**：传 `--fix-meta` 现在直接报 `flag provided but not defined` 并以非 0 退出
  （与 `--double-check` / `--gate-table` 一致）。
  共享代码全部保留：`headWithRetry`（flatten 与主复制路径的 `getSrcMeta` 仍在用）、
  `recordModeObject`（flatten 与 gate 的 `dst_missing`）、`claimLimit`、`modeRules`、`srcMetaOf`；
  共享测试替身（`metaMemStore` / `flakyHeadStore` / `failingListStore` / `errPutStore` /
  `TestHeadWithRetry`）从 `fix_meta_test.go` 搬到 `meta_helpers_test.go`。

- **第一层 gate 纳入 size 判定，新增 `src_updated`**：源端内容被保留 mtime 的方式覆盖过时
  （`cp -p` / `rsync -t` / `touch -r` / tar 解压 / 原地改写），第一层以前只比 mtime →
  直接 `GateSkip`，连目标端 Head 都不发，源目不一致完全静默。现在 mtime 未变但 size 变了
  判 `GateSrcUpdated`：**不复制**（目标端可能已被应用改写，自动覆盖一旦判错就是静默毁数据），
  只写 gate 表 `status='src_updated'` + 明细表（绕过 `--db-record-status` 白名单），
  job 记 `failed`、**退出码非 0**；由用户用 `--files-from` + `--force-update` 决定是否补。
  size 来自同一个 listing，**不增加任何 API 调用**。
  记录故意保持上次成功同步的 `source_mtime`/`source_size`，让告警持续到问题被解决——
  改写成当前值的话下一轮会判 `GateSkip`，这批 key 就被静默遗忘了。
  残留盲区（mtime 与 size 都未变）见 [已知限制](#已知限制)。

### 2026-12-17 修复

- **`--check-all` 与 `--update` 改为启动直接拒绝**：两者同用会让目标端更新对象在 checksum
  校验前被 `--update` 跳过，导致“全量校验”漏检。现在 `Sync()` 入口报错（含两个参数名），
  不再依赖文档提醒；`--check-all` 与 `--force-update` 仍可同用。
- **file 源 `--end` 边界统一为包含**：`ListAllWithDelimiter` 两处 `key >= end` 改为 `key > end`，
  与 `listAll` / S3 源 / `--scan` 的 `end` 语义一致（upstream 语义：last KEY to sync）。
  此前 file 源会漏掉 `--end` 指定的最后一个对象。
- **checkpoint 续跑不再回填上一轮计数**：`Found`、`skipped`、`copied` 等按本轮实际处理对象统计，
  修掉续跑时 unresolved/pending/failed 重判导致的重复累计（如 2 个对象显示 `Found: 4`）。
  checkpoint 仍恢复 prefix/pending/failed/multipart 等待办状态；旧 `Stats` 在加载时清零。
- **`--list-threads > 1` 出错 abort 不再泄漏 goroutine**：producer 提前返回时取消本轮 listing
  context、排空/关闭 listing 流、等待子 prefix goroutine；`abortSync` 关闭 `tasks` 并等待
  worker 退出后再做 job/DB 收尾。单测 `pkg/sync/hierarchical_listing_leak_test.go` 检查
  worker / listCommonPrefix / startProducer / filter 等 goroutine 均已退出。
- **提前结束不再读完整源端 listing**：`listAll` / `listCommonPrefix` / `ListAllWithDelimiter`
  接受本轮 context；`produce` 返回（`--limit` 提前完成或 listing 出错）后取消该 context，
  源/目标 listing 的 List 与发送立即返回并关闭 channel，不再为了排空而把整个源清单读完。
  `--limit` 大桶提前退出的性能回归已消除。
- **signal handler 不再泄漏**：`installSignalHandler` 返回停止函数；`Sync` 通过 defer 调用
  `signal.Stop` 并退出等待信号 goroutine。重复调用 `Sync` 不再累积 handler / 旧全局状态。
  单测 `TestSignalHandlerStopsAfterSync`。
- **delimiter listing 不支持时真正 fallback 单线程**：`listCommonPrefix` 改为同步执行首次
  `List`，可以把 `ErrNotSUP` 返回给 `startProducer` 并走 `startSingleProducer`；不再在
  goroutine 里把不支持错误转成 nil 哨兵后直接失败。单测
  `TestHierarchicalListingFallsBackWhenDelimiterUnsupported`。
- 相关回归：`TestCheckAllRejectsUpdate`、`TestListAllWithDelimiterInclusiveEnd`、
  `TestFileSourceEndInclusive`、`TestCheckpointResumeKeepsSrcUpdatedAlert`（新增计数断言）、
  `TestHierarchicalListingSuccess`、`TestHierarchicalListingErrorDoesNotLeakWorkers`、
  `TestFileLimitCleansListing`、`TestSignalHandlerStopsAfterSync`。

### 2026-12-23 复审修复

- **checkpoint 保留 size 标记包装**：`--check-all` 的 `markChecksum`（-4）和
  `markDeleteDst`（-2）用 `objWithSize`/`fileWithSize` 的 `Size()` 哨兵传递；旧 checkpoint
  只保存了被改过的 `size`，恢复后包装丢失，`--check-all` 续跑会用长度 -4 走
  `compObjPartBinary` 的零次循环而伪判 `equal`、记 skipped 并 exit 0。
  现在 checkpoint 额外保存原始 `size` 与 `size_marker`，恢复时重新包上 `withSize`；
  `compObjBinary` / `compObjPartBinary` 对负长度直接报错，旧损坏 checkpoint 会 failed，
  不再静默漏检。
  单测 `TestCheckpointSerializationPreservesSizeMarkers`、
  `TestCheckAllCheckpointResumePendingMarkChecksum`、
  `TestCompObjBinaryRejectsNegativeSize`。

### 2026-12-23 复审修复（第二批）

- **checkpoint 续跑重新走 gate/选择策略**：恢复出来的 pending/failed 对象不再把上一轮的
  listing 快照直接投给 worker，而是重新 Head 源与目标端并经 `produce` 的第一层 gate、
  第二层实时 Head、`--ignore-existing` / `--update` 判定；源端已不存在的 key 直接清除。
- **第二层 Head 失败写入 checkpoint**：Head 失败的对象会进 checkpoint 的 failed 集合，
  续跑一定会重试（此前只推进 `LastListedKey`，续跑可能 `failed: 0` 却没处理它）。
- **层级 listing 记录顶层 prefix 状态**：`startProducer` 入口即注册 prefix state，
  避免「root listing 未完成 + 尚未处理任何根对象」时 checkpoint 里没有 root，
  续跑静默漏掉未列出的根对象/兄弟前缀。
- **delimiter fallback 不再丢 `--start`**：`listAll` 在 `List` 不支持时把
  `ListAllWithDelimiter` 的流泵回原 channel，已由 `Head(start)` 送出的起点对象不会丢，
  `includeStart=false`（checkpoint 续跑）也不会重复起点；`--delete-dst` 下不再误删目标端起点对象。
- **层级 listing 先确认目标端支持再派发子 prefix**：dst 报 `ErrNotSUP` 时不再出现
  「子 producer 已开始复制 + fallback 单线程整棵重列」的重复处理。
- **`--limit` 统一走 `claimLimit` 且先处理 extra**：extra 删除不会把已占名额的源对象丢成
  `lost`，也不会把 `Limit` 扣成负数（负数此前等价于不限量）。
- **跨 `Sync()` 调用重置全局状态**：进度条、limiter、`srcDelayDel`/`dstDelayDel`、CSV 状态
  在每次 `Sync()` 入口重置；上一次运行的延迟删除列表不会再删到下一次运行的目标端。
- **第二层实时 Head 覆盖「目标端 listing 里没有该 key」**：门卫模式下即使 listing 快照里
  没有这个 key，也会实时 Head 一次再裁决（应用可能在 listing 期间写入目标端）。
  代价是门卫模式对「目标端确实不存在」的对象多一次 Head；`--gate=off` 不受影响。
- **`--delete-src-after` 失败不再写成成功**：源端删除失败时明细写 `failed`、gate 写 failed，
  不再出现「job failed 但明细 copied、gate success」。
- **checkpoint 保存不再与 `--limit` 数据竞争**：`Save` 对 `Config` 做快照（`Limit` 原子读取）。
- **scan 模式 CSV 写失败会让运行失败**：`Write`/`Flush`/`Close` 错误都会返回非 0，
  不再留下截断的 `--output` 文件却 exit 0。
- **参数校验**：`--list-threads` 必须 ≥ 1（0 会永久阻塞、负数 panic）；
  `--enable-checkpoint` 时 `--checkpoint-interval` 必须 > 0；
  `--scan`/`--scan-single` 明确拒绝 `--files-from`/`--limit`/`--max-failure`/`--checkpoint-*`
  （这些参数在 scan 模式下不生效）。
- **对象层取消不再泄漏**：`ListAllWithDelimiter` 的 per-walk worker 在 context 取消 / `--end`
  返回时都会退出；`withPrefix` / `chunkedEncrypted` / `redis` / `sharding` 的 `ListAll`
  发送都监听 context，取消后不会留下阻塞的 sender。
- **gate 基线 mtime 统一截断到整秒**：gate 表的 `source_mtime` 是 DATETIME（无小数秒），
  MySQL 写入带小数秒的值会**四舍五入**（`11:43:29.676` → `11:43:30`），而 `firstGate`
  按「截断到秒」比较——于是本地文件系统这类亚秒 mtime 的源，第一层快速门卫**永远命中不了**：
  每轮增量都退化成全量目标端 Head，gate 行还会被第二层改写成 `skipped`（连带 `dst_missing`
  检测失效）。现在写 gate 记录前统一截断到整秒（`gateMtime` + `SyncRecordV2.NormalizeForStorage`）。
  旧库里被四舍五入过的行会在下一次经过第二层时自动改写成正确基线（一轮自愈）。
  单测 `TestGateRecordsTruncateSourceMtime`、`TestFirstGateHitsWithTruncatedBaseline`。
- 相关回归：`pkg/object/list_cancel_test.go`、`pkg/sync/checkpoint_marker_test.go`、
  `pkg/sync/review_fixes_test.go`、`pkg/sync/gate_mtime_precision_test.go`。

### 2026-12-23 复审修复（第三批）

- **普通同步/worker 不再吞掉最终 `EndJob` 错误**：普通同步返回非 0 并保留 checkpoint，worker 也向上返回错误；
  避免对象复制完成但 MySQL job 收尾失败时仍被当成成功。回归测试 `TestSyncEndJobErrorFailsRun`。
- **checkpoint 配置校验补齐**：旧/损坏 checkpoint 缺少 `Config` 时安全判定不兼容并重新开始，不再空指针 panic；
  `--storage-class` 纳入配置校验，非默认值也进入 checkpoint 文件名哈希（默认配置旧文件名保持兼容）。
  回归测试 `TestCheckpointManagerValidateConfigMissingConfig` 及 storage-class 用例。
- **sharded listing 不再把后端错误当部分成功**：初始化阶段和合并阶段收到 nil 错误哨兵都会传播错误并取消其他分片，
  避免只返回部分对象。回归测试 `TestShardedListAllPropagatesInitialSourceError`、
  `TestShardedListAllPropagatesLaterSourceError`。
- **本轮自动化验证**：`go test ./pkg/sync/... ./pkg/object/... ./cmd/... -count=1`、
  `go test -race ./pkg/sync/... ./pkg/object/... -count=1`、`go vet ./pkg/sync/... ./pkg/object/... ./cmd/...`
  均通过；macOS arm64 与 Windows amd64 的 `-tags nogspt` 构建通过。未重跑真实 MySQL/MinIO，也未做 Windows 真机验收。

### 2026-12-24 统计计数修复

- **`checked/checkedBytes` 不再因 `--check-all` 多计**：复制前校验正常计数，复制后内容复验仍执行，
  但用 `countChecked=false` 调用 `checkSum`，同一对象只计一次；`--check-new` 的复制后校验仍正常计数。
  回归测试 `TestCheckAllCountsCheckedObjectOnce`。
- **信号 job 不再把 failed/deleted 写成 0**：新增 `signalJobInfo()` 统一填充 total、copied、skipped、failed、
  deleted、bytes，供信号 `EndJob(failed)` 使用。回归测试 `TestSignalJobInfoIncludesAllCounters`。
  信号计数仍是 worker 停止前的时点快照，且不写 lost 明细，中断后最终验收应重跑。
- **本轮验证**：完整单测 `go test ./pkg/sync/... ./pkg/object/... ./cmd/... -count=1`、竞态检测
  `go test -race ./pkg/sync/... ./pkg/object/... -count=1`、`go vet` 及 macOS/Windows `nogspt` 构建均通过。

### 历史修复摘记（2026-06 审查）

- `listAll` 通道缓冲 1000 → `maxResults*3`（适配亿级 listing）
- `config.Limit--` data race → `atomic.AddInt64`
- `flushBatch` 失败丢数据 → 保留 batch 下次重试（3 次后丢弃告警）
- `--dry` + `--max-failure` panic → goroutine 加 `!config.Dry` 保护
- `chunkedEncrypted` metadata 丢失 → 实现 `MetadataPutter` 委托
- `fix-meta` 不再依赖 S3 self-copy（COPY 假成功）→ `Get` + `PutWithMeta`
  （该功能已于 2026-12 整体删除，见上一节）
- 日志泄露 Access Key → `maskStorageURL()` 掩码
- SSH `StrictHostKeyChecking=no` → `accept-new`
- gate 表改为自增主键 + `key_hash` 唯一索引（老 MySQL 767 字节兼容），
  第一层查询改为 500 key/批的 IN 批量预取
- AsyncDbService 关闭 panic 修复（done 信号代替 close(ch)）
- 2026-08 复审修复：dry-run 负 size 入库、lost 对象 job 状态、worker 进程
  EndJob、gate 秒级 mtime 截断、restful/qiniu/dragonfly 响应体泄漏、
  qingstor/ks3/ibmcos/nfs nil 解引用、lost 诊断 100 万 key 封顶、
  信号退出码 128+信号值 + 中断时 EndJob 等（详见提交历史）

### 未实现的功能提案

以下均为提案，**当前未实现**：

- `--verify`：迁移完成后抽样/全量校验 ETag/CRC32C，输出校验报告（复用 scan + checksum，成本低）
- `--notify-webhook`：开始/完成/失败时 POST JSON 到 webhook（耗时、对象数、字节数、错误摘要）
- `--schedule`：内置 cron 定时触发增量同步（建议 `github.com/robfig/cron`）
- `--storage-class-filter`：按存储类过滤
- `--log-format json`：结构化日志输出
- `--gate-db`：让 gate 库名可配（当前固定为程序自建的 `juicefs_gate`）

### 待评估的优化项（2026-08 复审）

| # | 问题 | 建议 |
|---|------|------|
| 1 | gate 启用后同 key 决策改为纯 mtime 比较，内容变化但 mtime 未变的对象会被跳过 | 接受"mtime 为准"，或在 gate 分支补 size 校验 |
| 2 | 被第二层跳过的对象写 status=skipped，每轮增量重写 gate 记录（diff=false 时语义上已同步） | 可改 diff=false 的 skip 直接写 success，消除重复 UPSERT |
| 3 | AsyncDbService 与 gate 各自独立连接池（20+16） | gate 复用 mysqlService 的 `*sql.DB` |
| 4 | 批量 INSERT chunkSize=500 | 按 `max_allowed_packet` 提升到 1000-2000 减少往返 |
