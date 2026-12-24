# JuiceFS → S3 数据迁移与持续同步方案

> 基于 `juicefs sync`（sync-only fork）的 TB 级文件迁移 + 日常增量同步落地方案。
> **本版基于 `0358fd7`（主修复提交 `e9bf937` + 实测补丁 `0358fd7`）于 2026-12-15 重新实测**，
> 取代 2026-12-11 版。**本机 macOS + 隔离 MySQL 26.10（13310）+ MinIO（19010）实际跑通**，
> 测试实录与环境见[附录 A](#附录-a本机实测实录2026-12-15)。
> **2026-12-17 更新**：文中“`--check-all --update` 漏检”为修复前实测；现该组合在 `Sync()` 入口
> 直接报错。file 源 `--end` 已改为包含边界；checkpoint 续跑计数改按本轮重新统计；
> 层级 listing 出错 abort 的 goroutine 泄漏已修复。历史叙述保留作问题背景。
> **2026-12-23 更新**：checkpoint 续跑恢复的 pending/failed 对象会重新走两层 gate 与选择策略；
> 第二层 Head 失败写入 checkpoint（续跑必重试）；层级 listing 记录顶层 prefix 状态；
> delimiter fallback 不再丢 `--start`；`--limit` 与 extra 删除统一原子 claim；
> 门卫模式下对「目标端 listing 里没有的 key」也做实时 Head；`--delete-src-after` 失败按 failed 落库；
> scan 模式拒绝 `--files-from`/`--limit`/`--max-failure`/`--checkpoint-*`，CSV 写失败返回非 0。
>
> **2026-12-23 上线复审补充**：普通同步/worker 的最终 `EndJob` 失败不再被吞掉，会返回非 0；
> 普通同步同时保留 checkpoint。checkpoint 缺少配置时安全重置，`--storage-class` 纳入配置校验；
> sharded listing 的任一后端错误都会向上传播，不再返回部分成功。文中的 API trace 均为
> `0358fd7` 历史实测；当前版本的新对象也会实时 Head，相关当前开销只按代码推导，未重跑 MinIO。
> 本轮完整单测、race、vet 及 macOS/Windows `nogspt` 构建已通过；未做 Windows 真机或生产同构环境验收。
>
> **部署形态：`juicefs.exe` 跑在 Windows 本机，源是本地目录（NTFS）**，目标为 S3 兼容存储。
> Windows 特有的前提修正、编译方式与边界见 [7.5 Windows 源端](#75-windows-源端)。
> ⚠️ 附录 A 的实测是在 macOS 上做的；**Windows 侧只验证到「交叉编译通过 + 代码路径确认覆盖」，未实机跑过**。

---

## 0. 相比 2026-12-11 版的变更

| # | 旧版说法 / 旧行为 | 当前行为（含历史实测依据） | 影响 |
|---|---|---|---|
| 1 | 日常增量要加 `--update`，靠 mtime 判断 | **gate 生效时 `--update` 完全不参与同 key 决策**：两层 gate 接管；第二层本来就用 `dst.mtime >= src.mtime` 跳过、保护目标端新数据。新命令去掉 `--update`；它只在无 gate 的普通分支（无 `--db` / `--gate=off` / `--check-all` 自动关 gate / `--flatten`）里按旧语义生效 | 日常命令简化；不要再把 `--update` 当安全开关 |
| 2 | `--check-all` 会被 gate 的 GateSkip 跳过 | `--check-all` **自动关闭本轮两层 gate**，走无门卫校验；**实测带 `--db` 抓到 2 个同大小同 mtime 差异并重传，gate 表未被写**；`--gate=on + --check-all` 直接报错；修复前 `--check-all --update` 会在普通分支先跳过（见 2.3）。**2026-12-17 起该组合启动直接报错** | 兜底恢复；必须去掉 `--update` 再跑 check-all |
| 3 | `src_updated` 只看 size 变化 | `src_updated` 即使 size 回到旧 baseline 也**继续告警/非 0 退出**（不发 Head、不复制）；源 mtime **变旧**不再当作“未变”，会进入第二层实时 Head（实测 `skipped` 记录） | 见 2.6；不能靠“再跑一次”自动清告警 |
| 4 | checkpoint 续跑可能漏掉 `src_updated` / `dst_missing` | checkpoint 持久化 `unresolved_keys`；续跑前显式重判，仍有告警则继续保留；`--files-from` 精确 key 不再被当 prefix 展开；`--dry` 不读写删 checkpoint | 见 2.7 与附录 A |
| 5 | `--files-from` 目录项/错误处理不明确 | 支持 `dir/` 目录前缀与精确 key；单个 key 的 Head/复制错误计入 `failed`；Scanner 读取错误让命令失败；缺失 key 仍忽略 | 见 2.8 |
| 6 | `--list-threads > 1` 的问题 | 层级 listing 错误不再静默成功；`--start/--end` 自动退回单线程 listing。修复前实测 `file` 源的 `--end` 是排他上界；**2026-12-17 起已改为包含边界** | 见 2.8；范围命令与对象存储一致 |
| 7 | flatten 不支持 `--check-change`；各模式收尾不完整 | `--flatten --check-change` 生效（传输中改源 → failed）；信号收尾不再依赖 checkpoint；scan/scan-single/flatten 出错也 Close+EndJob(failed)；AsyncDbService 丢明细会报错 | 见 2.4 / 2.8 |
| 8 | `--db` 可与 worker/manager 混用 | **`--db` 与 `--worker`/`--manager` 启动即报错**（各自建 job 会矛盾）；`--worker` 仍可在无 `--db` 时使用 | 多节点方案不能带审计 DB |
| 9 | 测试遗漏 | 实测额外发现并修复两处：`--scan` 把目录条目算成 `missing`；`--checkpoint-file` 无 checkpoint 可删时打 warning（`0358fd7`） | 见附录 A.13 / A.9 |
| 10 | `--delete-src` / `--perms` 可用 | 已移除，传入即 `flag provided but not defined`；保留 `--delete-src-after` / `--delete-dst` | 命令速查卡已更新 |

---

## 1. 需求与结论

**需求**：应用通过指定文件目录，将文件系统内的文件传到指定 S3；文件名不变但内容可能变化；需要可追溯每次同步了哪些文件。

| 问题 | 结论 |
|---|---|
| 能否实现 | ✅ `juicefs sync` 就是为「任意目录 → S3」设计的 |
| 内容变了会漏传吗 | **启用 `--db`（默认两层 gate）时**：mtime 变了（变新或变旧）→ 第二层 Head 裁决；mtime 没变但 size 变了 → `src_updated` 告警；mtime+size 都没变 → 仍可能漏（见 2.6 盲区），用 `--check-all` 兜底 |
| TB 级怎么做 | 首次全量 + 周期增量；**日常增量在 gate 下不需要 `--update`**；`--check-all` 只做定期兜底且不要和 `--update` 同用 |
| 源文件删除会删 S3 吗 | **不会**（默认零删除）。源删后 destination 留下 `extra`；`--delete-dst` 才显式删除（实测 `deleted: 1`） |
| 怎么审计 | `--db` 落 MySQL，每次运行一条 job + 每文件明细；gate 表跨运行保存基线 |
| MySQL 建几个库 | **三个**：`sync_jobs` + `juicefs_sync` + `juicefs_gate`，**全部由程序自动创建**，DSN 里的库名不起作用；用 `--scan` 时另建 `scan_jobs`/`scan_sync`，`--scan-single` 建 `single_scan_jobs`/`single_scan` |
| 推荐日常参数 | `--gate=on --db <URL> --db-record-status copied,skipped,failed --check-new`（可选 `--enable-checkpoint`）；**不要加 `--update`** |
| 多 worker + gate | 不支持：`--db` 与 `--worker`/`--manager` 互斥（启动即 FATAL） |

---

## 2. 关键机制（决策依据）

### 2.1 gate 开启时（默认）同 key 怎么决策

设 `--db` 且 gate 成功启用（非 `--check-all`、非 scan/flatten）：

1. **第一层（gate DB，免费）**：用当前 listing 的 mtime + size 与 gate 记录比对；
2. **第二层（实时 Head）**：对第一层放行且非 `--force-update` 的对象发 `Head`（最多 3 次重试），
   **无论目标端 listing 是否已列出同 key**；
3. 只有变化/无基线/失败对象才会发生 S3 Head；未变对象零目标端 Head（见 7.4 历史实测 trace）。

第一层判定（`firstGate`，`pkg/sync/gate.go`）：

| gate 记录 / 当前 listing | 动作 | 第二层 Head？ |
|---|---|---|
| 无记录，或 `status` 不是 `success` / `src_updated`（failed/skipped） | 放行第二层 | 非 force-update 时实时 Head，无论目标端 listing 是否有同 key |
| `success` 且 mtime（截断到秒）相等、size 相等 | `GateSkip`（消费 dst listing 游标；dst listing 没该 key则 `dst_missing`） | **否** |
| `success` 但 mtime 不相等（变新或变旧） | 放行第二层 | 是 |
| `success` mtime 相等但 size 变了 | `GateSrcUpdated`：记 `src_updated`、不复制、告警、退出码非 0 | **否** |
| `src_updated` 且 mtime 仍相等 | 无论 size 是新的值、还是回到了旧 baseline，都继续 `GateSrcUpdated` | **否** |

第二层判定（`secondGate`，只比 mtime）：

| 实时 Head 结果 | 动作 |
|---|---|
| 目标端不存在，且未开 `--existing` | 发送复制（新对象） |
| 目标端不存在，且开了 `--existing` | 跳过 |
| `dst.mtime >= src.mtime` | 跳过，保护目标端较新数据；写 gate `skipped`（`diff`=目标大小不等时为 1） |
| `dst.mtime < src.mtime` | 发送复制 |
| Head 失败（重试后） | 记 `failed`，**不覆盖**目标端，写 failed gate 记录，退出码非 0 |
| `--force-update` | 不 Head，直接发送复制（覆盖） |

> `src_updated` 的 size 回到旧 baseline 仍不回到 `GateSkip`、且不发 Head；详见 2.6。
> 源 mtime 变旧会进入第二层 Head（实测会把 gate 行改为 `skipped`）；以前当“未变”直接跳过是错的。

### 2.2 `--update` 的真实语义（普通分支）与 gate 的关系

**`--update` 只看 mtime，不是“内容发生变化就复制”。** 在**未启用 gate** 的普通分支
（无 `--db` / `--gate=off` / 初始化降级 / `--check-all` 自动关闭 gate / `--flatten`）：

| 条件（目标端已有对象） | 未开 `--update` | 开启 `--update` |
|---|---|---|
| size 不同 | 复制 | 取决于 mtime：`src.mtime > dst.mtime` 才复制 |
| size 相同但 src mtime 更新 | 默认跳过 | 复制 |
| src mtime 更旧或相等 | 默认按 size 判断 | 跳过（保护目标端） |

- 未开 `--check-all` 时，`--update` 下 `src.mtime <= dst.mtime` 都跳过；**size 变了但 mtime 没更新也不会复制**。
- mtime 按秒比较（`.Unix()`）；同一秒内的修改可能判不出来。
- **gate 生效时，`--update` 不参与同 key 决策**：上两张表已经完全接管复制/跳过；加不加结果相同。
  第二层本来就有 `dst.mtime >= src.mtime` 的跳过保护，所以 gate 下不需要再写 `--update`。
- `--force-update` 恒覆盖、`--ignore-existing` 由 dst listing 直接跳过，它们优先于上述规则。
- **`--check-all` 与 `--update` 同用的坑**：`--check-all` 会自动关闭 gate、回到普通分支；此时
  若 `dst.mtime > src.mtime`，普通分支会先走 `--update` 的跳过分支，**不会进入 checksum 校验**。
  实测：30 个对象里 2 个隐藏差异一个没抓（`checked: 0`）。要做全量校验时禁止同时开 `--update`。

### 2.3 `--check-new` / `--check-all` / `--check-change`

- **`--check-new`**：本次新上传的文件，传完后从 S3 回读并与源比 CRC32；不一致记 `failed`。
  源校验和在流中顺带算；目标端回读有网络成本。**首次迁移和日常增量建议常开**（只对本次复制对象生效）。
- **`--check-all`**：对所有对象做内容校验。**本轮自动关闭两层 gate**（`--gate=on` 直接报错），
  不论带不带 `--db` 都走同一个无门卫校验分支；带 `--db` 时只写明细，**不写 gate 表**。
  实测带 `--db` 抓出 `dirA/fileA12.txt`、`dirA/fileA14.txt` 并重传，gate 表更新前后逐行一致。
  **不要和 `--update` 同用**（见 2.2）。代价高，只做定期兜底。
- **`--check-change`**：复制完成后确认源对象在传输期间没有变化（mtime/size）。
  `--flatten` 模式同样支持；实测用 `--bwlimit` 放慢并在传输中 touch 源，copy 后报
  `changed during sync` 并记 failed。非 flatten 模式也支持（`copyData` 后 `checkChange`）。
- 三者区别：`--check-new` 校验“本次传的”；`--check-all` 校验“全部（含未变）”；`--check-change` 校验“传输中源没变”。

### 2.4 `--db`：审计 + 双层 gate

`--db mysql://user:pass@host:3306/<任意库名>`（库名不起作用）自动建出三个库并启用两层 gate：

| 库 | 表 | 内容 |
|----|----|------|
| `sync_jobs` | `sync_jobs` | 每次运行一行：job id、源/目标 URL、起止时间、计数、状态 |
| `juicefs_sync` | `objects_<job_id>` | 每次运行新建一张表：每个对象的 key、size、status、error_msg、起止时间 |
| `juicefs_gate` | `sync_records_v2_<hash>` | 跨运行复用：每个 key 一行，存上次成功同步的 mtime/size 和当前状态 |

> 完整表结构、字段含义见 [README 的 MySQL 数据表详解](README.md#mysql-数据表详解)。

- `--db-record-status` 默认只记 `copied,failed`；本方案显式指定 `copied,skipped,failed`。
  **例外**：`dst_missing` 与 `src_updated` 始终绕过白名单落库。
- gate 表名 = `sync_records_v2_<md5(src|dst)[:8]>`，同一个 src/dst 固定；不同目标前缀各自一张。
- **权限语义**：权限不足（MySQL 1044/1142）一律致命；无建库权限但库已存在且可访问 → WARNING 后继续。
  非权限类失败（不可达等）`--gate auto` 下降级无 gate 并告警，`--gate on` 下致命。
- **`--db` 不能与 `--worker`/`--manager` 同用**（启动即 FATAL），因为每个进程会各自创建 job/明细表且无法汇总。
- **异步明细写入丢记录会让退出码非 0**：`AsyncDbService.Close()` 若丢弃过对象记录（重试耗尽/通道满）会返回错误，
  job 记 `failed`、退出码非 0，并尽量保存 checkpoint。`--max-failure` 触发 `os.Exit(1)` 的路径仍会显式 flush gate buffer。
- **最终 `EndJob` 失败也会让普通同步/worker 返回非 0**：普通同步保留 checkpoint，避免对象已复制但 job 收尾失败时
  被调度系统当成成功；worker 会返回 `worker end db job` 错误。
- **生产普通同步建议显式 `--gate=on`**：`auto` 在 MySQL 不可达等非权限错误下可能降级为无 gate、无 job/对象明细
  但仍继续复制并 exit 0。`--check-all` 与 `--gate=on` 互斥，校验任务需另行核验退出码和 job 状态。
- **信号**：只要本轮持有 checkpoint / DB / gate / CSV 任一状态，SIGINT/SIGTERM 都会收尾
  （保存 checkpoint（若启用）、flush DB/gate/CSV、EndJob(failed)）并以 `128+信号值` 退出。
  不再要求必须开启 checkpoint。实测无 checkpoint 的 `--db` 运行被 SIGTERM：exit=143，job=failed，有 end_time。
- **scan 模式数据库**：`--scan` 用 `scan_jobs.sync_jobs` + `scan_sync.objects_<jobid>`；
  `--scan-single` 用 `single_scan_jobs.sync_jobs` + `single_scan.scan_file_<ts>`；
  `--flatten --db` 复用正常同步那组 `sync_jobs`/`juicefs_sync`。

### 2.5 删除语义（重要）

- 所有删除逻辑由 `--delete-dst`、`--delete-src-after` 显式打开
  （`--delete-src` 与 `--perms` 已移除，传入即 unknown flag）。
- **不带这些参数 = 零删除**。源文件删除后，下次同步只是列举不到，S3 副本原样保留（`extra`）。
  实测：Run 1 后删 `fileA05`，Run 2 输出 `extra: 1`、目标对象仍在；加 `--delete-dst` 后
  `deleted: 1`、目标端变回 30 个。
- `deleted` 是 DB 记录过滤词；不用删除参数不会出现。本方案默认不使用 `--delete-dst`（备份“可恢复”诉求）。
- 衍生影响：S3 只增不减，存储量会累积。

### 2.6 `src_updated`、`dst_missing` 与 gate 的持续告警

**为什么需要**：源端被保留 mtime 的方式覆盖（`cp -p` / `rsync -t` / `touch -r` / tar 解压），
且**大小变了**。旧逻辑只看 mtime → 静默漏同步；现在第一层把 size 也纳入判定（listing 免费携带）。

| 行为 | 说明 |
|------|------|
| **不复制** | 目标端可能已被应用改写，自动覆盖一旦判错就是静默毁数据 |
| 写 gate 表 | `status='src_updated'`，**保持上次成功同步的 `source_mtime`/`source_size`** |
| 写明细表 | `status='src_updated'`，绕过 `--db-record-status` 白名单 |
| 收尾告警 | 全量数量 + 前 20 个样本（key、源大小变化 / 回到 baseline 说明） |
| **退出码非 0** | job 记 `failed` |

**关键设计：信号持续到问题被解决**

- 上次成功同步 baseline 为 `(mtime=M0, size=4096)`；源文件被保留 mtime 地改到 5000 字节：
  本轮 `GateSrcUpdated`，不复制，gate 行仍保留 `source_size=4096`（旧 baseline），`error_msg`
  记录 `source size changed 4096 -> 5000 ...`。
- **即使之后源 size 又回到 4096、mtime 仍为 M0**：只要 `status=src_updated`，第一层仍返回
  `GateSrcUpdated`；**不发送第二层 Head、不复制、退出码仍非 0**。实测 error_msg 变为
  `source remains flagged src_updated: its size is back to the recorded baseline 4096 bytes ...`。
- 原因：size 回到 baseline 不能证明内容等于上次成功同步的副本；如果静默变回 `GateSkip`，未解决告警会丢。
- **只有真正成功同步并 `RecordSuccess`** 才把 gate 行写回 `success`（例如源 mtime 后续变了、第二层判定
  需要复制；或用户确认后 `--files-from <清单> --force-update` 补同步）。实测补同步后 `status=success`、`source_size=5000`。

**处置流程**：

```sql
SELECT `key`, source_size, error_msg FROM juicefs_gate.sync_records_v2_<hash>
WHERE status = 'src_updated';
```

```bash
# 人工确认目标端确实是旧副本（不是应用写进去的新数据）后，只对这些 key 强制覆盖
mysql -N -e "SELECT \`key\` FROM juicefs_gate.sync_records_v2_<hash> WHERE status='src_updated'" > resync.txt
./juicefs sync --gate=on --files-from resync.txt --force-update --no-https \
  --db "mysql://syncuser:syncpass@dbhost:3306/sync_jobs" \
  --db-record-status copied,skipped,failed \
  /data/mydir/ s3://mybucket/prefix/
```

> ⚠️ **不要直接全量 `--force-update`**——那会覆盖应用写进目标端的数据。
> **补同步必须带同一个 `--db`**（建议显式 `--gate=on`）：不带 DB 只会复制目标端，不会执行 gate `RecordSuccess`，
> 下一轮仍会继续告警。
> 配合 checkpoint 续跑时，`src_updated`/`dst_missing` 会存进 checkpoint 的 `unresolved_keys`，
> 重跑会显式重判（不会因 prefix 已列完而消失，见 2.7）。

**mtime 变旧（新语义）**：源 mtime 与 gate 记录不等（包括变旧，如恢复旧备份）时第一层不再
`GateSkip`，而是放行第二层 Head；实测把 `dirB/fileB02.txt` 的 mtime 改到 2020-01-02 后，
trace 只有它 1 次 `HeadObject`，第二层以 `dst.mtime >= src.mtime` 跳过，gate 行变为
`status='skipped'`、`source_mtime=2020-01-02 11:04:05`、`diff=0`。

**`dst_missing`**：gate 说同步过、但目标端 listing 里没有该 key → 记 `dst_missing` 明细，
**不自动补复制**，job failed、退出码非 0。目标端删除可能是业务主动的，是否恢复由用户用
`--force-update` 决定。全部对象 dst-missing 时收尾额外提示检查 SRC/DST 尾斜杠是否一致。

**残留盲区**：mtime 和 size **都**没变（同长度原地改写）时，listing 层面没有任何信号，
第一层直接 `GateSkip`。收尾打印 INFO 告知快速路径跳过了多少个对象；**不逐条列出**。
需要内容校验时用 `--check-all`（自动关闭 gate，且**不要带 `--update`**，见 2.3）。

### 2.7 checkpoint、断点续跑与 `--dry`

- `--enable-checkpoint`：`CheckpointManager` 把每个 prefix 的 `LastListedKey`、pending/failed、
  multipart 上传状态、delay-delete 列表，以及尚未解决的 `src_updated`/`dst_missing` key
  （`unresolved_keys`）存成 JSON。默认存目标端对象存储；`--checkpoint-file DIR` 改存本地
  （原子写：临时文件 + rename）。正常成功完成后删除。
- **未解决告警跨续跑**：续跑时先取出 `unresolved_keys` 显式重判（不依赖重新 listing）；仍存在
  就继续告警/非 0 退出并写回 checkpoint。若只剩 unresolved key 而没有 prefix/multipart 状态，
  则走 fresh full scan 重新发现。实测详见附录 A Run 6。
- **配置哈希/校验**：`--preserve-meta`、`--transform-meta`、`--delete-src-after`、`--inplace`、
  `--storage-class`、`--files-from` 内容 MD5 都进入校验；配置或清单内容变了会换 checkpoint 文件名并从头开始。
  默认配置旧 checkpoint 文件名不变（removed flags 占位固定 false）；旧/损坏 checkpoint 缺少配置快照时
  安全判定不兼容并重新开始，不会 panic。
- **`--files-from` checkpoint**：精确 key 只处理该 key（不会展开成字符串前缀）；目录项 `dir/`
  仍按 prefix 恢复；pending/failed 任务恢复后只处理对应 key。实测 a/ab/abc 中只列 a，
  中断后恢复只同步 a（不传 ab/abc）。
- **`--dry` 与 checkpoint**：`--dry --enable-checkpoint` 完全忽略断点——**不读取、不写入、不删除**
  已有 checkpoint（`--checkpoint-force-reset` 也不删）。实测 dry 前后 checkpoint 文件 sha256 一致；
  之后恢复源并可读，原 checkpoint 正常续跑并删除。
- `--checkpoint-force-reset`：从头开始并覆盖已有断点。
- 实测修复：本地 `--checkpoint-file` 下成功完成但本来无 checkpoint 时，之前会打
  `Failed to delete checkpoint after completion: no such file or directory`；现在忽略 `os.ErrNotExist`
  （`0358fd7`）。目标端 checkpoint 删除本身幂等。
- `--max-failure`：达到阈值收尾（`os.Exit(1)` 不跑 defer，所以收尾显式刷 gate buffer）；
  checkpoint 在失败时保留。

### 2.8 其他边界行为（本次实测/修复）

- **`--files-from`**
  - 每行一个对象 key；也支持目录前缀行（如 `dirA/`；目录对象不带尾斜杠也可）。
  - 不存在的 key 计入 `Ignored N non-existent paths`，不失败（实测 `Ignored 1` + 11 个对象）。
  - 单个 key 的 Head/复制错误计入 `failed`、退出码非 0；`bufio.Scanner` 错误（如 70KB 超长行）
    直接返回错误（`token too long`，exit 1，不继续当成功）。**error 消息不要只看日志，退出码非 0**。
- **`--list-threads > 1` 与 `--start/--end`**
  - 层级 listing 的 `store.List` 错误通过 nil 哨兵传到 produce → 运行失败，不再只打 ERROR 后成功。
  - 使用 `--start`/`--end` 时自动退回单线程 listing，保证范围精确；实测 `--list-threads 4 --list-depth 2` 正常全量/增量。
  - **file 后端 `--end` 已统一为包含上界**（2026-12-17 修复）：`--start dirA/fileA11.txt --end dirA/fileA12.txt`
    包含 `fileA11`/`fileA12`；`--end dirA/fileA13.txt` 包含到 `fileA13`（`--list-threads 1` 与 4 结果一致，
    与对象存储 / `--scan` 的 `end` 语义一致）。修复前为排他上界（当时需要把下一个 key 作为 `--end`）。
- **`--flatten`**
  - 按 basename 平铺；`--check-change` 生效；`--links` / `--inplace` 在 flatten 下目前忽略；
  - `--flatten` 与 `--delete-dst`/`--check-all`/`--check-new`/`--scan`/`--dirs`/`--worker`/
    `--start`/`--end`/`--checkpoint-*`/`--files-from` 互斥。
  - Head 驱动判重，默认按 size / `--update` 按 mtime / `--force-update` 覆盖；Head 失败 / 同名冲突记 failed。
- **`--scan` / `--scan-single`**
  - 不逐对象 Head（双 List 归并 / 单桶 List；仅显式 `--start` 时 Head 起点 key），
    `--scan` 明细的 `source_mtime`/`target_mtime` 有值（missing 行 `target_mtime` 为 NULL、
    extra 行 `source_mtime` 为 NULL），`--scan-single` 只有 `source_mtime`（正常同步两列均为 NULL）。
  - `--scan`/`--scan-single` 明确拒绝 `--files-from`/`--limit`/`--max-failure`/`--checkpoint-*`
    （这些参数在 scan 模式下不生效）；CSV 写失败会让运行失败并返回非 0。
  - 实测修复：此前 file 源会把目录条目（含根 `""`、`dirA/`、`dirB/`）误计为 `missing`
    （30 文件报 `33 objects, matches: 30, missing: 3, extra: 1`）；现在默认 `--dirs=false` 时与
    正常同步一致跳过目录条目（`30 objects, matches: 30, missing: 0, extra: 1`；`--scan-single 30 objects`）。
- **`--db` + `--worker`/`--manager` 互斥**：启动即 FATAL（`--db cannot be combined with --worker/--manager...`）。
- **`--check-all` + `--gate=on` 互斥**：启动即 FATAL。
- **`--gate=off`**：`--db` 仍写明细，但没有两层 gate；`--update` 回到普通分支；`src_updated`/`dst_missing` 不再检测。
- **`--max-failure`**：见 2.7。SIGINT/SIGTERM 收尾见 2.4。
- **`--check-all` 与 `--update` 同用**：见 2.2 的坑，不要这样跑全量校验。

---

## 3. 架构

```
应用写文件 (/data/mydir, mtime 随内容更新；也可能有保留 mtime 的写入)
        │
        ▼
┌─ juicefs sync ──────────────────────────────────────────────┐
│ 首次全量 → 周期增量（cron + flock）                         │
│ --db：两次 gate（DB mtime+size → 实时 Head mtime）+ 审计明细 │
│ --check-new 传后 CRC32 校验；--check-change 传输中源不变检查 │
│ --enable-checkpoint：prefix/pending/failed/quarantined key  │
│ 失败清单 + src_updated/dst_missing 告警 + 非 0 退出码        │
└──────────────────────────────────────────────────────────────┘
        │
        ▼
   s3://mybucket/prefix/（只增不减；默认不删除）
        │
        ▼
   MySQL（sync_jobs / juicefs_sync / juicefs_gate）+ Prometheus + 按次日志
```

---

## 4. 实施步骤

### 4.1 准备

```bash
# 编译（Linux/macOS）
cd <本仓库> && make          # 产出 ./juicefs

# 编译（Windows 本机部署，源是本地目录）—— 必须加 -tags nogspt，见 7.5
GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -tags nogspt -o juicefs.exe .

# MySQL：不需要预先建库。程序会自建 sync_jobs / juicefs_sync / juicefs_gate 三个库
# （DSN 里的库名不起作用）。账号无 CREATE DATABASE 权限时，才需要 DBA 预建这三个库。
# 扫描模式另建 scan_jobs/scan_sync 或 single_scan_jobs/single_scan。

# S3 凭证（推荐环境变量，勿写命令行）
export AWS_ACCESS_KEY_ID=xxx
export AWS_SECRET_ACCESS_KEY=xxx
```

S3 账号所需权限：`s3:ListBucket`、`s3:PutObject`、`s3:GetObject`（校验回读用）。
运行机建议与 S3 同 region、内网。

### 4.2 首次全量迁移（执行一次）

> ⚠️ **三个格式硬要求**（2026-12-15 复测仍成立）：
> 1. **flags 必须全部放在 SRC/DST 两个位置参数之前**，否则 `This command accept at most 2 arguments but got [...]`；
> 2. **SRC 与 DST 结尾的 `/` 必须一致**（都带或都不带），否则 `SRC and DST should both end with path separator or not!`；
> 3. 非 AWS 的自建 S3（MinIO/Ceph 等）默认探测 https，需显式加 `--no-https`，否则报
>    `http: server gave HTTP response to HTTPS client` 并 FATAL。

```bash
./juicefs sync \
  --gate=on -p 50 --check-new --enable-checkpoint \
  --db "mysql://syncuser:syncpass@dbhost:3306/sync_jobs" \
  --db-record-status copied,skipped,failed \
  --no-https \
  /data/mydir/ s3://mybucket/prefix/
```

- **不要加 `--update`**：开了 `--db` 后 gate 自己处理 mtime/size 保护，`--update` 不参与同 key 决策。
- 首次全量通常没有 gate 基线；当前版本会先对每个源对象实时 Head 目标端（即使目标 listing 没有同 key），
  确认不存在后上传，`--check-new` 再回读校验新上传对象。
- 中断/失败：原命令重跑，checkpoint 续跑（`--checkpoint-file` 可改本地目录）；换机器续跑需 checkpoint 在目标端。
- 迁移期间应用持续写入：收尾时原命令再跑一次（gate 会跳过未变对象，成本主要是 listing）；想先看差异用 `--scan`。
- 想推倒重来：`--checkpoint-force-reset`。`--double-check` 已移除，不要再加。
- 连接串：AWS `s3://bucket.s3.region.amazonaws.com/prefix/`；自建端点用 path-style `s3://AK:SK@host:port/bucket/prefix/`。

### 4.3 日常增量同步

```bash
#!/usr/bin/env bash
set -u

LOCK=/tmp/juicefs-sync.lock
LOG_DIR=/opt/juicefs/logs
RETENTION_DAYS=30

exec 9>"$LOCK"
flock -n 9 || exit 0

mkdir -p "$LOG_DIR"
LOG="$LOG_DIR/sync-incr-$(date +%Y%m%d-%H%M%S).log"

/opt/juicefs/juicefs sync \
  --gate=on -p 20 --check-new \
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
- 日常增量**不带 `--update`**（gate 生效时它无作用；保留也不改变结果，但容易误导）。
- 每次运行幂等；failed/缺失记录下一次会自动重试；`src_updated`/`dst_missing` 需人工确认。
- 日志按次切分，与 DB `sync_jobs` 一行对应（日志头有 `Syncing to db with job ID: xxx`）。
- 退出码非 0：failed/lost 对象、`dst_missing`、`src_updated` 都需要脚本区分处理。
- 若不用 `--db`（无 gate）：可加 `--update` 用 mtime 替代默认 size 判断，但会失去 `src_updated`/`dst_missing` 检测。

### 4.4 定期全量校验（抓同长度原地改写）

`--check-all` 自动关闭本轮两层 gate（`--gate=on` 会直接报错），带 `--db` 也能真正逐对象校验：
明细仍落 MySQL，**本轮不写 gate 表**。**一定不要同时加 `--update`**（目标端更新时普通分支会先跳过、
不进入校验；实测 2 个隐藏差异一个没抓）。

```bash
# 推荐：带 --db 保留明细审计；自动关闭 gate；不带 --update
./juicefs sync --db mysql://root@127.0.0.1:3310 --check-all -p 20 --no-https \
  /data/mydir/ s3://mybucket/prefix/

# 或完全不带 --db
./juicefs sync --check-all -p 20 --no-https /data/mydir/ s3://mybucket/prefix/
```

`--force-update` 全量覆盖仍可用（代价最大，且会覆盖目标端应用写入的数据）；不要常态化。
需要 `--gate=on` 严格保护时不能与 `--check-all` 同用（启动报错）。

### 4.5 处理 `src_updated` / `dst_missing`

```bash
# 1. 查清单（把 <hash> 换成实际表名）
mysql -h dbhost -u syncuser -p -N -e \
  "SELECT \`key\` FROM juicefs_gate.sync_records_v2_<hash> WHERE status='src_updated'" > resync.txt

# 2. 人工确认目标端确实是旧副本（不是应用新写入的数据）后，只补这些 key
./juicefs sync --gate=on --files-from resync.txt --force-update --no-https \
  --db "mysql://syncuser:syncpass@dbhost:3306/sync_jobs" \
  --db-record-status copied,skipped,failed \
  /data/mydir/ s3://mybucket/prefix/
```

- `dst_missing`：查 `juicefs_sync.objects_<job_id> WHERE status='dst_missing'`；不要自动补回，
  确认后用 `--files-from <清单> --force-update` 或全量 `--force-update`（代价大）。
- 不要在未确认时全量 `--force-update`：会覆盖应用已写入目标端的数据。
- `src_updated` 的 size 回到旧 baseline **不会自动消除**（见 2.6）；必须成功同步/强制补。
- **上述补同步命令不能省略 `--db`**：必须与日常任务使用同一连接，成功复制后才会写回 gate `success` 并清告警。
- 启用 checkpoint 时，未解决 key 续跑会继续告警（2.7）。

### 4.6 checkpoint 使用要点

- 首次全量/大迁移建议开 `--enable-checkpoint`；单机可用 `--checkpoint-file DIR` 避免目标桶临时对象。
- 失败/中断后原命令重跑续传；`--checkpoint-force-reset` 重头来。
- `--dry` 与 checkpoint 同用时本轮忽略断点、不读写删；要看 dry-run 预览不用管旧断点。
- 配置 hash 含 checkpoint 相关 flag、`--files-from` 内容摘要、meta/inplace/delete-src-after/storage-class 等；
  改了 flag 会换 checkpoint 文件，旧文件可能残留在桶里计为 `extra`（注意事项 7）；
  旧/损坏 checkpoint 缺少配置快照时安全重置，不会 panic。
- 本地 checkpoint 目录里会看到 `.juicefs-sync-checkpoint.<hash>.json`；完成后自动删除。

---

## 5. 审计与监控

### 5.1 SQL 查询

```sql
-- 每次运行汇总
SELECT id, start_time, end_time, total_objects, copied_objects,
       skipped_objects, failed_objects, deleted_objects, total_bytes, status
FROM sync_jobs.sync_jobs ORDER BY id DESC;

-- 某次传了哪些（表名 = objects_<job id>，在 juicefs_sync 库）
SELECT source_key, size, status, start_time, end_time
FROM juicefs_sync.objects_<job_id> WHERE status = 'copied';

-- 失败清单
SELECT source_key, error_msg FROM juicefs_sync.objects_<job_id> WHERE status = 'failed';

-- 源端已更新但没同步（需人工确认后补）
SELECT `key`, source_size, error_msg, updated_at
FROM juicefs_gate.sync_records_v2_<hash> WHERE status = 'src_updated';

-- 源目已分叉（第二层保护跳过）
SELECT `key`, source_size, target_size FROM juicefs_gate.sync_records_v2_<hash>
WHERE status = 'skipped' AND diff = 1;

-- 目标端被外部删除、没自动补复制
SELECT source_key, error_msg FROM juicefs_sync.objects_<job_id> WHERE status = 'dst_missing';
```

### 5.2 日志排障

```bash
ls -t /opt/juicefs/logs/ | head -1
grep -iE "fail|don't match" /opt/juicefs/logs/sync-incr-xxx.log
grep "job ID" /opt/juicefs/logs/sync-incr-xxx.log
grep -E "src-updated|dst-missing|unresolved|Re-checking" /opt/juicefs/logs/sync-incr-xxx.log
grep "Gate records:" /opt/juicefs/logs/sync-incr-xxx.log
```

### 5.3 指标

`--metrics`（默认 `127.0.0.1:9567`）暴露 `juicefs_sync_*` 指标：copied/skipped/failed 对象数与字节数，接 Prometheus 看趋势。

---

## 6. 异常处理速查

| 情况 | 做法 |
|---|---|
| 任务中断 | 原命令重跑，checkpoint 续传；看 `Loaded checkpoint` / `Re-checking ... unresolved` |
| 个别文件 failed | 重跑自动修复；查明细 `error_msg`；`--db` 下未成功记录会再次进入第二层 |
| `src-updated: N` 且退出码非 0 | 查 gate `status='src_updated'`，确认目标端是旧副本后用 `--files-from` + `--force-update` 补（2.6） |
| 源 size 回到 baseline 仍报 `src-updated` | 预期的“未解决”持续告警；成功同步才清除（不要等它自动消失） |
| `dst-missing: N` | 目标端对象被外部删除；确认业务意图，补回用 `--force-update` |
| 怀疑漏传（人工拷入带旧 mtime 的同大小文件） | 只能 `--check-all`（带/不带 `--db` 均可，自动关 gate）；**不要同时加 `--update`** |
| 想确认两端一致 | `--scan --db ...`（零 Head 归并；目录条目已修复，不再计 missing） |
| 源 mtime 变旧（恢复旧备份） | 会进第二层 Head 被 dst.mtime 保护跳过（gate 变 skipped）；不是漏传，确认后再补 |
| `--files-from` 报 token too long / 读取错误 | 检查清单行长度/权限；exit 非 0，不完整清单不会当成功 |
| `--list-threads > 1` 搭配范围 | 自动退回单线程；file 源 `--end` 为包含上界（2026-12-17 修复） |
| 想推倒重来 | `--checkpoint-force-reset` |
| S3 端清理历史文件 | 手动删；同步不会自动删（除非 `--delete-dst`），也不会误传回去 |

---

## 7. 注意事项与边界

1. **mtime 是信任基石**：应用写文件必须更新 mtime。保留旧 mtime 的写入：大小变了 → `src_updated`；
   大小没变 → 残留盲区，只能 `--check-all` 定期兜底（自动关 gate，**不能带 `--update`**）。
   ⚠️ Windows NTFS 上请按 [7.5](#75-windows-源端) 修正理解（robocopy 等保留时间戳是常态）。
2. **S3 存储只增不减**：默认零删除（备份语义），留意存储用量。
3. **`--db` 与双层 gate 绑定**：不带 `--db` 就没有 gate（仍有默认 size / `--update` mtime 规则）。
   无 gate 时每次未变对象最多从 listing 比较，不发目标端 Head；但也**失去 `src_updated` / `dst_missing` 检测**。
4. **MySQL 可用性**：非权限类失败下 `--gate=auto` 可能降级为无 gate、无 job/对象明细但仍继续复制并 exit 0；
   权限类失败致命。生产普通同步应显式 `--gate=on` 并监控 DB。异步明细写丢弃、最终 `EndJob` 失败会让退出码非 0。
5. **cron 不要用 nohup**：无终端环境免疫 SIGHUP；按次切分日志靠脚本。
6. **凭证不落命令行**：用环境变量或 `~/.aws/credentials`。
7. **checkpoint 文件名含配置哈希**（`--check-all` / `--check-new` / `--files-from` 摘要 /
   `--preserve-meta` / `--inplace` / `--delete-src-after` / `--storage-class` 等）：改了这些 flag 就换 checkpoint 文件，
   旧的会留在桶里被计 `extra`。`src_updated`/`dst_missing`/failed/最终 `EndJob` 失败时普通同步 checkpoint 保留；
   未解决 key 记入 `unresolved_keys` 并在续跑时重判；`--dry` 不读取/写入/删除 checkpoint。
   成功完成后若本来无 checkpoint，现在不再报删除 warning。
8. **明细表不自动清理**：每次新建 `objects_<job_id>`，需定期归档/清理；**不要删 gate 表**。
9. **FATAL 退出的 job 正确记 `failed` 并写 `end_time`**，但空 `objects_` 明细表仍会留下。
10. **`--check-all` + `--gate=on` 互斥**；`--check-all` 自动关 gate；**`--check-all` + `--update` 启动报错**（2026-12-17 修复）。
11. **`--db` 与 `--worker`/`--manager` 互斥**（启动 FATAL）；多节点同步不要依赖 DB 审计/gate。
12. **`--list-threads > 1` 与 `--start/--end`**：自动退回单线程；file 源 `--end` 为包含上界（2026-12-17 修复）；
    层级 listing 错误会失败（不再静默成功）。
13. **`--files-from`**：精确 key 不展开；支持目录前缀；Head/读取/Scanner 错误计入 failed/退出非 0；
    不存在的 key 忽略。
14. **scan 模式会跳过目录条目**（默认 `--dirs=false`；已修复误报 missing）。`--scan` 的 `extra` 才是
    源上没有、目标端多出的对象。

### 7.1 TDSQL 兼容性

**问：支持 TDSQL 吗？** 支持。DB 层驱动为标准 `go-sql-driver/mysql`，走 MySQL 协议；用到的语法
（`ENGINE=InnoDB`、`utf8mb4`、`AUTO_INCREMENT`、`DATETIME`、`UNIQUE KEY`、批量 `IN` 查询、
`ON DUPLICATE KEY UPDATE`）TDSQL 兼容。

三个实操注意点：
1. **库由程序自建**：三个库不依赖 DSN 库名。有建库权限无需干预；没有则 DBA 预建。
2. **分布式 TDSQL 的 shardkey 约束**：默认 DDL 未考虑 shardkey；分布式版建议请 DBA 按 README DDL 手工建表
   （程序用 `CREATE TABLE IF NOT EXISTS`；可按 `key_hash` 做 shardkey）。TDSQL-C/单机版无此问题。
3. **表数量增长**：每次运行建一张 `objects_<job_id>` 明细表；增量频率建议 30 分钟～1 小时起，并定期归档旧表。

**验证**：小规模试跑，日志出现 `Two-layer gate enabled with table: sync_records_v2_xxx (database: juicefs_gate)`
且该库中有记录，即全链路通。

### 7.2 可以不用 `--db` / gate 吗？

可以。不带 `--db`（或 `--gate=off`）就没有两层 gate，走普通分支：
- 默认按 size 判断；`--update` 按 mtime；`--check-all` 逐对象校验（没有 gate 可被短路，但 **不要加 `--update`**）。
- 每次仍是两端全量列举 + 内存归并；未变对象没有逐对象目标端 Head（普通分支用 listing 里的 mtime/size）。
- **失去 `src_updated` 检测**：保留 mtime 且大小变化会重新变成静默漏传；`dst_missing` 也不检测；
  gate 的持续告警/基线能力都没有。
- 不要求结构化审计时，可去掉 `--db`，日志 + Prometheus 足够；但生产建议保留 `--db`。

### 7.3 开启 gate 后的实际影响（历史实测 + 当前代码复审）

1. **同 key 决策被 gate 接管**：`--update` 不再参与；第二层按实时 dst mtime 保护目标端。
   未变（success + mtime+size 等）→ 0 目标端 Head；mtime 变了（新/旧）→ 1 次 Head；
   **当前代码中，新对象即使不在 dst listing 中也会先实时 Head，再确认复制**。`0358fd7` 历史版本的新对象直接复制、无 Head。
2. **请求成本**：以下为 `0358fd7` 历史实测，不代表当前版本的全部 API 次数：
   - 无变更增量：`s3.ListObjectsV2` 1 次，Per-object Head/Put/Get 全为 0；`skipped: 30`。当前代码在这条路径上仍是 0 Head。
   - 5 项变异：历史 trace 为 `ListObjectsV2` 1、`HeadObject` 2（fileA01、dirB/fileB01.txt）、`PutObject` 3、`GetObject` 3（`--check-new` 回读）。
   - 按当前代码推导，同一 30 对象首次全量预计 **30 次 Head**；同一 5 项变异预计 **3 次 Head**
     （新增 fileA99 也 Head）；无变更增量仍预计 0 次。前两项尚未在当前版本重跑 MinIO trace，不能当作实测值。
   - 被跳过的 skipped/失败 gate 记录每次仍会走第二层 Head（需重新确认）；`--check-all` 关闭 gate 不走这两层。
   - 新增成本：每 500 key 一批 gate 查询 + 变化/成功记录异步 upsert（不阻塞传输）。
3. **失败自愈**：gate 记录 failed/缺失 → 第二层重试；mtime older → 第二层 Head（实测 1 次）。
4. **持续告警**：`src_updated` 即使 size 回到 baseline 仍持续；失败/重复运行不丢；checkpoint `unresolved_keys` 跨续跑。
5. **注意**：① gate 表勿删；② `src_updated`/`dst_missing` 会让退出码非 0；③ `--db` 不能与 worker/manager 同用；
   ④ 清明细不影响 gate。

### 7.4 周期同步时 gate 能省掉全量列举吗？

**问：每次 `--check-new`（不开 `--update`）是每次全量 ListObjects 后按 mtime 识别，还是走 gate 只看变化的？**

是前者：**每次运行仍然全量列举两端**（源目录遍历 + 目标 ListObjects）；gate 省掉的是**未变对象的逐对象
目标端 Head**，不是 listing。完整流程：
1. 全量源 listing → 2. 全量目标端 listing → 3. 批量查 gate（每 500）→ 未变 success 直接 GateSkip（不再 Head）
→ 4. 第一层放行且非 force-update 的对象做实时 Head，按结果上传/跳过 + `--check-new` 回读 → 5. gate upsert。
历史实测无变更：1 次 `ListObjectsV2`、0 次 `HeadObject`/`GetObject`/`PutObject`，当前代码在这条路径上仍为 0 Head。
历史 5 项变异为 2 次 Head；按当前代码推导应为 3 次（新增对象也 Head），尚未重跑 trace。
**没有变化的周期运行成本 ≈ 两端列举 + DB 批量查询；只有第一层放行且非 force-update 的对象才有 Head/传输。**

### 7.5 Windows 源端

本方案实际部署形态：**`juicefs.exe` 跑在 Windows 本机，源是本地目录（NTFS）**，目标 S3。

#### 支持性：支持

代码有 Windows 专门分支（平台适配非“能编译但没测”）：

| 位置 | 作用 |
|---|---|
| `cmd/sync.go` `isFilePath` | 识别盘符路径 `C:\...` |
| `cmd/sync.go` 位置参数处理 | 本地路径的 `\` 归一化成 `/` |
| `cmd/sync.go` `createSyncStorage` | Windows 路径转成 `file:///C:/a/b/c` |
| `pkg/object/file.go` `newDisk` | 剥掉前导 `/`，还原 `C:/a/b/c` |
| `pkg/object/file_windows.go` | `getOwnerGroup` 返回空、`Chtimes` 走 `os.Chtimes` |
| `pkg/sync/sync.go` `parseRule` | `--include`/`--exclude` 规则 `\` 转 `/` |

`pkg/sync` 没有 unix-only 硬依赖（只有 `syscall.SIGINT/SIGTERM` 和若干 Windows 同样定义的 errno 常量）。

**编译（重要）**：Makefile 的 `juicefs.exe` 依赖 mingw + WinFsp SDK，且没写 `nogspt`。最简：

```bash
GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -tags nogspt -o juicefs.exe .
```

不加 `nogspt` 会因 `gspt` CGO 库无 Windows 版本而编译失败（仓库有 `//go:build nogspt` noop 实现）。
2026-12-11 交叉编译通过；本次（2026-12-15）未在 Windows 真机跑，仅沿用代码路径结论。

> **不要被官方文档误导**：JuiceFS 官方 Windows 说明是**挂载（mount）**，需要 WinFsp；`sync` 不挂载，
> **不需要 WinFsp**，那些挂载问题不适用。
> ⚠️ **未实机验证**：第一次上真机先拿小目录试跑，确认 listing / mtime / gate 落库三项正常再上全量。

#### 路径写法

直接本地路径即可，不需要 `cifs://`（那是 Linux 上源为 Windows 共享盘时用）。

```powershell
.\juicefs.exe sync --gate=on -p 20 --check-new `
  --db "mysql://syncuser:syncpass@dbhost:3306/sync_jobs" `
  --db-record-status copied,skipped,failed `
  --no-https `
  C:/data/mydir/ s3://mybucket/prefix/
```

- `C:/data/mydir/` 和 `C:\data\mydir\` 都能用；**尾斜杠硬要求不变**：SRC 与 DST 必须同时带或同时不带。
- flags 全部放两个位置参数之前。
- **不要用 UNC 路径**（`\\server\share\dir\`）：root 归一化可能出 `//` 前缀、与 `path.Join` 拼出的路径对不上，
  可能列举不到对象（未实机验证）。共享盘先 `net use Z: \\server\share` 映射盘符。
- 不使用 `--update`（gate 生效时它无关）；如果要 `--gate=off` 的普通模式，再按 2.2 自行决定是否加。

#### mtime 前提的三点修正

1. **时间戳只保证在写句柄关闭后正确**。微软：*"The only guarantee about a file time stamp is that
   the file time is correctly reflected when the handle that makes the change is closed."*
   → 应用持续打开、不断追加写的文件（日志/DB）sync 读到的 mtime 可能滞后；避开高峰或确认写完关闭。
2. **文件隧道（file system tunneling）不影响 mtime** ✅。删/改名后约 15 秒内重建同名文件会沿用旧创建时间/8.3 短名，
   但**不保留最后写入时间**；safe-save 后 mtime 仍是新的。
3. **Windows 上保留时间戳的写入更常见**：`robocopy` 默认 `/COPY:DAT` 保留时间戳，备份软件/部分同步客户端一样。
   `src_updated` 要抓的场景在 Windows 上是常态，必须监控 `status='src_updated'`（SQL 见 5.1）。

gate 比较前 mtime 截断到秒（`DATETIME` 列；`gate.go` 的 `Truncate(time.Second)`）。NTFS 100ns 精度，
截断后：同一秒内改写 + **大小变了** → `src_updated`；同一秒内改写 + **大小没变** → 盲区（只能 `--check-all`，且不能带 `--update`）。
**源 mtime 变旧**（恢复旧备份）也会进第二层 Head；不要把它当“未变”。

#### 其他 Windows 特有边界

- **大小写不敏感**：NTFS 默认不区分大小写，S3 key 区分。改名 `a.txt`→`A.TXT` 会新增 key，旧的变 extra。
- **文件独占锁**：被独占锁住读不了 → failed（error_msg）；释放后重跑自动补。
- **长路径**：传统 `MAX_PATH` 260 字符；深层目录+长中文名可能报路径错误。
- **符号链接 / junction**：建议 `--exclude` 掉，避免循环或重复上传。
- **调度**：Windows 用任务计划程序 + `.bat`；防重入用哨兵文件或 PowerShell 互斥量；日志按次切分。
- **日志与路径**：把 `ls`/`grep` 换成 `Get-ChildItem`/`Select-String`，或用 Git Bash/WSL。
- **flatten**：`--links`/`--inplace` 目前忽略；Windows 下同样适用。

---

## 8. 命令速查卡

```bash
# 首次全量（flags 前置；自建 S3 加 --no-https；不要 --update）
./juicefs sync \
  --gate=on -p 50 --check-new --enable-checkpoint \
  --db mysql://syncuser:syncpass@dbhost:3306/sync_jobs \
  --db-record-status copied,skipped,failed \
  --no-https /data/mydir/ s3://mybucket/prefix/

# 日常增量（gate 生效；不要 --update）
./juicefs sync \
  --gate=on -p 20 --check-new \
  --db mysql://syncuser:syncpass@dbhost:3306/sync_jobs \
  --db-record-status copied,skipped,failed \
  --no-https /data/mydir/ s3://mybucket/prefix/

# 定期全量校验（自动关 gate；带 --db 也可；不要 --update）
./juicefs sync --db mysql://root@127.0.0.1:3310 --check-all -p 20 --no-https \
  /data/mydir/ s3://mybucket/prefix/

# 处理 src_updated（确认目标端是旧副本后）
mysql -N -e "SELECT \`key\` FROM juicefs_gate.sync_records_v2_<hash> WHERE status='src_updated'" > resync.txt
./juicefs sync --gate=on --files-from resync.txt --force-update --no-https \
  --db "mysql://syncuser:syncpass@dbhost:3306/sync_jobs" \
  --db-record-status copied,skipped,failed \
  /data/mydir/ s3://mybucket/prefix/

# 只扫描不传输（零 Head 归并；目录条目不会误报 missing）
./juicefs sync --scan --db ... /data/mydir/ s3://mybucket/prefix/

# 只读预览（checkpoint 模式下不读写/不删断点）
./juicefs sync --dry --enable-checkpoint --checkpoint-file DIR --no-https /data/mydir/ s3://mybucket/prefix/

# 单桶盘点
./juicefs sync --scan-single --db ... /data/mydir/
```

---

## 附录 A：本机实测实录（2026-12-15）

**环境**（全部本机原生运行，未用 Docker；不碰宿主机已有服务）：

- 代码：`0358fd7`（主修复 `e9bf937` + 实测补丁 `0358fd7`），`go build` 产出；Go 1.26.3 darwin/arm64
- MySQL 26.10.0：隔离实例端口 **13310**，datadir `.tmp/jfs-review-20261215/mysql_data`（空密码 root）
- MinIO RELEASE.2025-10-15：端口 **19010**，bucket `testbucket`，测试前缀 `prefix/`
- 源：`.tmp/jfs-review-20261215/src/`，30 个文件共 **122880 B**：`fileA01..fileA10`（根）、
  `dirA/fileA11.txt..fileA20.txt`、`dirB/fileB01.txt..fileB10.txt`（每文件初始 4096 B）
- 统一命令格式：`juicefs sync --no-https -p N [flags] "$SRC_URL" "$DST_URL"`
  - SRC：`file://<BASE>/src/`；DST：`s3://minioadmin:minioadmin@127.0.0.1:19010/testbucket/prefix/`
  - DB：`mysql://root@127.0.0.1:13310/`
- 原始日志与 trace：`.tmp/jfs-review-20261215/logs/`（gitignored）；关键结果列于下
- 单元测试同时验证：`go test ./pkg/sync/... ./cmd/... -count=1`、`go test -race ./pkg/sync/...`
  均通过；`go vet` / `go test -run '^$' ./...` 通过

### A.1 Run 1 — 首次全量

命令加入 `--check-new --enable-checkpoint --db "$DB" --db-record-status copied,skipped,failed -p 16`。
结果：**exit 0**

```
Two-layer gate enabled with table: sync_records_v2_4d28b9a0 (database: juicefs_gate)
No checkpoint found, starting fresh
Found: 30, excluded: 0 (0 B), skipped: 0 (0 B), copied: 30 (120.00 KiB), extra: 0 (0 B), checked: 30 (120.00 KiB), failed: 0
Gate records: 30 saved, 0 dropped
```

- 程序自动建出 `sync_jobs` / `juicefs_sync` / `juicefs_gate` 三个库。
- gate 表 30 行全 `success`、`source_size=4096`、`target_size=0`；job `completed`、30/30/0；
  明细表 `objects_<job>` 30 行 `copied`，`source_mtime`/`target_mtime` 全 NULL。
- 目标桶 30 对象；**checkpoint 对象未残留**（成功后已删除）。

### A.2 Run 1b — 无变更增量 + API trace

用 `mc admin trace --json --call s3` 记录 MinIO 请求，执行无变更增量：

```
Found: 30, excluded: 0 (0 B), skipped: 30 (120.00 KiB), copied: 0 (0 B), extra: 0 (0 B), checked: 0 (0 B), failed: 0
```

- trace：**`s3.ListObjectsV2: 1`；`s3.HeadObject`/`s3.GetObject`/`s3.PutObject` 全为 0**。
- gate：`0 saved`；job `completed`（30 skipped）。
- 结论：未变对象没有逐对象目标端 Head，请求只剩目标端 listing（+ DB 批量查询）。

### A.3 Run 2 — 5 项变异（同时抓 trace）

| 操作 | 结果 |
|---|---|
| `fileA01`：同大小 4096 B 改内容、mtime 更新 | 重传 ✅ |
| `dirB/fileB01.txt`：4096→5000 B，mtime 更新 | 重传 ✅ |
| `fileA99`：新增 38 B 对象 | 上传 ✅，gate 新增记录 |
| `fileA05`：源上删除 | S3 原样保留，`extra: 1`，明细无记录 |
| `dirA/fileA12.txt`：同大小改内容、恢复旧 mtime | **未重传**（GateSkip；S3 仍旧内容） |

汇总（**exit 0**）：

```
Found: 31, skipped: 27 (108.00 KiB), copied: 3 (8.92 KiB), extra: 1 (4.00 KiB), checked: 3 (8.92 KiB), failed: 0
```

- trace：`ListObjectsV2: 1`、**`HeadObject: 2`**、`PutObject: 3`、`GetObject: 3`（`--check-new` 回读）。
  Head 路径正好是 `fileA01` 和 `dirB/fileB01.txt`；新对象 `fileA99`（dst listing 不存在）与
  `fileA12`（GateSkip）都**没有 Head**。**这是 `0358fd7` 的历史行为**；当前版本 `fileA99` 也会实时 Head，
  因此同一组操作按代码推导应为 3 次 Head，尚未在当前版本重跑 trace。
- job：completed，`total=31, copied=3, skipped=27`；明细同样 3 copied/27 skipped；extra 不入明细。
- gate：`fileA01`/`fileB01` 更新为新的 `source_mtime`/size；新增 `fileA99` success；
  `fileA05` 保留旧 success；`fileA12` 仍是 success + 旧 mtime/size。

### A.4 Run 2' — `src_updated` 与 size 回到 baseline（新修复实测）

1. 将 `dirA/fileA13.txt` 从 4096 B 改成 5000 B，并把 mtime 精确恢复为 baseline：**exit 1**

```
Found: 31, skipped: 30 (117.80 KiB), copied: 0 (0 B), extra: 1 (4.00 KiB), checked: 0, failed: 0, src-updated: 1
```

- gate：`status='src_updated'`, `source_size=4096`（旧 baseline）, `diff=1`,
  `source_mtime` 未变；`error_msg`: `source size changed 4096 -> 5000 bytes while mtime stayed ...`;
- 明细有 1 条 `src_updated`（绕过 `--db-record-status`）；job `failed`；目标端仍是 4096 B 旧内容。
- 同批 `fileA12` 的 gate 仍 `success`（未误报）。

2. 再把 `fileA13` 改回 **4096 B**（新内容、mtime 仍 M0）→ 再跑：**exit 1**

```
Found: 31, skipped: 30 (116.92 KiB), copied: 0 (0 B), extra: 1 (4.00 KiB), checked: 0, failed: 0, src-updated: 1
First 1 of them (...): [dirA/fileA13.txt (src size returned to baseline 4096 B; previous src_updated still unresolved)]
```

- gate 仍 `src_updated`、`source_size=4096`；`error_msg`：
  `source remains flagged src_updated: its size is back to the recorded baseline 4096 bytes ...`;
- 目标端大小 4096 B，但 sha256 仍与当前源不同（未覆盖）；job `failed`。
- **结论：size 回到 baseline 不会自动消除未解决告警，也不发 Head/不复制。**

3. 将 `fileA13` 设为最终 5000 B（mtime 保持旧）→ 用 `resync.txt` 仅列 `dirA/fileA13.txt`。
   以下是当前安全写法（历史实录省略了 DB，不能直接照抄；补同步必须带同一个 `--db` 才能清 gate 告警）：

```
./juicefs sync --gate=on --db "$DB" --db-record-status copied,skipped,failed \
  --files-from resync.txt --force-update ...
Found: 1, skipped: 0, copied: 1 (4.88 KiB), extra: 0, checked: 1 (4.88 KiB), failed: 0   exit 0
```

- gate 行回到 `status='success'`、`source_size=5000`；目标 5000 B；告警闭环。

### A.5 Run 2-old — 源 mtime 变旧（新修复实测）

把 `dirB/fileB02.txt` 的 mtime 改到 `2020-01-02 11:04:05`（大小/内容不变），跑增量并 trace：

```
Found: 31, skipped: 30 (117.80 KiB), copied: 0, extra: 1, checked: 0, failed: 0
29 object(s) were skipped by the first-layer gate ...
```

- trace：`ListObjectsV2: 1`, **`HeadObject: 1`**，path = `/testbucket/prefix/dirB/fileB02.txt`。
- 第二层以 `dst.mtime >= src.mtime` 跳过；gate 行：`status='skipped'`,
  `source_mtime=2020-01-02 11:04:05`, `source_size=4096`, `target_size=4096`, `diff=0`。
- 结论：mtime 变旧不再当“未变”直接 GateSkip；进入第二层 Head 并被目标端较新版本保护。

### A.6 Run 3 — `--check-all`（新修复实测）

隐藏差异探针：`dirA/fileA12.txt`（Run2 已变，gate success）和 `dirA/fileA14.txt`
（本次同大小改内容 + 恢复旧 mtime）。两者目标端都仍是旧内容；gate 行 `updated_at` 在 `12:08:26`。

**Run 3a — 带 `--db` + `--check-all --update`（修复前实测，确认坑；现在启动直接报错）**

```
Two-layer gate disabled by --check-all; running without gate ...
Found: 31, skipped: 30 (117.80 KiB), copied: 0 (0 B), extra: 1 (4.00 KiB), checked: 0 (0 B), failed: 0   exit 0
```

- `--update` 先在普通分支因 `dst.mtime > src.mtime` 跳过，**0 个 checked**；两个隐藏差异都未被抓。
- gate 表哈希前后一致。

**Run 3b — 带 `--db` + `--check-all`（不带 --update）**

```
Two-layer gate disabled by --check-all ...
Checked dirA/fileA14.txt OK (but NOT equal)
Checked dirA/fileA12.txt OK (but NOT equal)
Found: 31, skipped: 28 (109.80 KiB), copied: 2 (8.00 KiB), extra: 1 (4.00 KiB), checked: 32 (125.80 KiB), failed: 0   exit 0
```

- job completed（total 31, copied 2, skipped 28）；明细 2 copied/28 skipped；
- 两个探针的目标 sha256 与源一致；**gate 表前后逐行快照哈希一致**（没有写 gate），
  gate 行仍是 `success` + 旧 baseline（`source_size=4096`, `updated_at=12:08:26`）。
- 注：上面的 `checked: 32` 是历史版本的重复计数（2 个 copied 对象各被算了两次）。
  2026-12-24 起 `checked` 按唯一对象计数，同一用例的当前预期为 30；历史日志保留不改。

**Run 3c — `--gate=on --check-all`**

```
FATAL: --gate=on is not supported with --check-all: --check-all verifies every object and cannot be short-circuited by the two-layer gate
```

exit 1；日志会先打印 `Syncing to db with job ID`，但 `sync_jobs` 行数不变（验证为 10→10，未 StartJob）。

**Run 3d — 无 `--db` 的 `--check-all`**

再对 `dirA/fileA15.txt` 做同大小/旧 mtime 差异，运行 `sync --check-all --no-https`：

```
Checked dirA/fileA15.txt OK (but NOT equal)
Found: 31, skipped: 29 (113.80 KiB), copied: 1 (4.00 KiB), extra: 1 (4.00 KiB), checked: 31 (121.80 KiB), failed: 0   exit 0
```

- 目标 sha256 = 源；MySQL job 数不变（10→10，无审计 DB）。无 `--db` 也能校验并修复。

### A.7 Run 4 — `--list-threads`、`--start/--end`

- 全量：`--list-threads 4 --list-depth 2` 到新前缀 `hier/`：`Found: 30, copied: 30`，目标 30；
  无变更再跑：`Found: 30, skipped: 30, copied: 0`，exit 0。
- 范围（`--start dirA/fileA11.txt --end dirA/fileA12.txt`，新前缀 `range/`，list-threads 4）：
  修复前 `Found: 1, copied: 1`，目标只有 `fileA11.txt`（file 后端当时把 `--end` 当排他上界）；
  **2026-12-17 起 `--end` 是包含上界**（与 S3 / `--scan` 一致），现在这条命令会同步
  `fileA11.txt` 与 `fileA12.txt` 两个对象。
- 将 `--end` 改为 `dirA/fileA13.txt`（新前缀 `range2/`，list-threads 4）：`Found: 3, copied: 3`，
  目标为 `dirA/fileA11.txt`、`dirA/fileA12.txt`、`dirA/fileA13.txt`。
- 结论：`--list-threads > 1` 与 `--start/--end` 同用自动退回单线程，范围正确；
  **分片时下一段的 `--start` 必须是上一段 `--end` 之后的下一个 key**（两端都是包含边界，
  不能把同一个 key 同时用作上一段 end 和下一段 start，否则该对象会被两段各同步一次）。
- 补充（2026-12-23）：delimiter fallback（file 等后端）不再丢 `--start` 指定的平铺 key，
  checkpoint 续跑（`includeStart=false`）也不会重复起点 key；`--delete-dst` 下不再误删目标端起点对象。
- 层级 listing 的 List 错误由单测 `TestHierarchicalListingErrorFails` 覆盖（错误经 nil 哨兵传播 → Sync 失败）。

### A.8 Run 5 — `--files-from`（目录前缀 / 缺口 / Scanner 错误）

1. 清单：`dirA/`、`fileA01`、`no-such-key`，新前缀 `ff/`：

```
Ignored 1 non-existent paths from the file list
Found: 11, excluded: 0, skipped: 0, copied: 11 (44.88 KiB), extra: 0, failed: 0   exit 0
```

目标 11 个：`dirA/fileA11..fileA20.txt` 10 个 + `fileA01`（目录前缀仍支持）。

2. 超长行（70KB）清单，新前缀 `ffscan/`：

```
ERROR: read .../files-from-too-long.txt: bufio.Scanner: token too long
FATAL: read ...: bufio.Scanner: token too long   exit 1
```

`Found: 0`、目标 0 对象（不再默默当成功）。

3. **精确 key 的 checkpoint 续跑**（验证 #7 修复）：源 `a`(内容 7B)、`ab`、`abc`，清单只写 `a`；
   先把 `a` chmod 000：

- 第一次（`--enable-checkpoint --checkpoint-file ffckpt-state --files-from ...`）：
  `Found: 1, copied: 0, failed: 1`，exit 1；checkpoint 生成；
- chmod 644 后同命令重跑：`Loaded checkpoint ...`，`Found: 2, copied: 1 (7 B), failed: 0`，exit 0；
- 目标前缀 `ffckpt/` **只有 `a`**，没有 `ab`/`abc`（旧 bug 会把 `a` 当 prefix 展开）；checkpoint 自动清除。

### A.9 Run 6 — checkpoint 未解决告警跨续跑（#5/#10）

使用独立源 `ckpt-src/`（`a.txt` 5 B，baseline）和目标 `ckpt/`，checkpoint 目录 `ckpt-state/`。
命令带 `--enable-checkpoint --checkpoint-file ckpt-state --db ... -p 1`。

1. 初始全量：`Found: 1, copied: 1`；gate a `success`；checkpoint 自动删除。
2. 把 `a.txt` 改 6 B（mtime 保持 baseline）并新建 `c.txt`（7 B，`chmod 000`）：
   `Found: 2, skipped: 1, copied: 0, failed: 1, src-updated: 1`，exit 1。
   checkpoint 文件生成，JSON 关键内容：
   ```
   unresolved_keys: {"a.txt": {}}
   prefix_state: {"": {"list_done": true, "pending_keys": [], "failed_keys": ["c.txt"]}}
   ```
3. `chmod 644 c.txt` 后同命令重跑：
   - 日志：`Loaded checkpoint ...` / **`Checkpoint has 1 unresolved object(s) to re-check`** /
     `Re-checking 1 unresolved object(s) from checkpoint`
   - `Found: 4, skipped: 2, copied: 1 (7 B), failed: 0, src-updated: 1`，exit 1。
   - `c.txt` 被补传（目标 7 B）且 prefix_state 清空；checkpoint 仍保留，`unresolved_keys` 仍是 `a.txt`。
4. 再跑一次（只剩 unresolved，无 prefix 状态）：
   - 日志：`Loaded empty checkpoint, starting fresh` /
     `Checkpoint had 1 unresolved object(s); the fresh scan will re-check them`
   - `Found: 2, skipped: 2, copied: 0, src-updated: 1`，exit 1；checkpoint 仍在。
5. 解决：`a.txt` 保持 6 B，使用 `--gate=on --db "$DB" --db-record-status copied,skipped,failed
   --files-from ckpt-resync.txt --force-update`（无 checkpoint flag）是当前安全写法；历史实录省略了 DB，
   不能照抄。结果：`Found: 1, copied: 1 (6 B)`，exit 0；gate a 回到 `success`、`source_size=6`。
6. 用原 checkpoint 命令再跑：加载到 unresolved 但 fresh scan 重判 → `Found: 2, skipped: 2, copied: 0`，
   exit 0；checkpoint 文件删除（目录空）。
- 观察到：Run 6 的 step 0（本地 checkpoint 首次成功全量）曾列 warning
  `Failed to delete checkpoint after completion: ... no such file or directory`；`0358fd7` 修复后，
  新跑 `dry2` 成功完成不再出现该 warning。

### A.10 Run 7 — `--dry` 不读写/删除 checkpoint（#10）

无 `--db`；源 `dry-src/`：`ok.txt`（10 B）+ `locked.txt`（14 B，`chmod 000`）；目标 `dry/`；
checkpoint 目录 `dry-state/`。

1. 第一次 `--enable-checkpoint --checkpoint-file dry-state`：`ok.txt` copied、locked failed，exit 1；
   checkpoint 文件生成（sha256 `b66e44...`）。
2. 原命令加 `--dry`：

```
--dry: checkpoint is disabled for this run (existing checkpoints are not read, written, or deleted)
Found: 2, skipped: 1 (10 B), copied: 1 (14 B), extra: 0   exit 0
```

- dry 前后 checkpoint **sha256 完全一致、mtime 不变**；gate 无（无 db）。
3. `chmod 644 locked.txt` 后用正常 checkpoint 命令续跑：
   `Loaded checkpoint ...`；`Found: 3, copied: 2 (24 B), failed: 0`，exit 0；
   目标 `ok.txt`/`locked.txt` 齐；checkpoint 目录清空。

### A.11 Run 8 — 信号收尾（无 checkpoint，有 `--db`）

源 `signal-src/big.bin` 16 MiB；`-p 1 --bwlimit 10 --db ...`（无 `--enable-checkpoint`），
运行 2 秒后发 SIGTERM：

```
Received signal terminated, finalizing...
exit = 143
job 127_testbucket_signal_...: status=failed, total_objects=0, copied=0, skipped=0, failed=0,
end_time 非 NULL (start=12:11:30, end=12:11:32)
```

- 结论：即使没有 checkpoint，`--db` 运行收到信号也会收尾并正确写 job failed/end_time；
  不再残留 `running`。
- 未出现 `signal: killed` 的默认退出；退出码 143 = 128+15。

### A.12 Run 9 — `--flatten --check-change`（#8）

1. 正常：源 `flat-src/{d1/a.txt,d2/b.txt}`（各 6 B），目标 `flat/`，`--flatten --check-change --db ...`：
   `Flatten complete: handled 2, copied 2, skipped 0, errors 0`，exit 0；
   目标只有 basename `a.txt`、`b.txt`（各 6 B）。
2. 失败：源 `flatfail-src/sub/big.bin` 8 MiB，`--flatten --check-change --bwlimit 10 -p 1`；
   等 `Running flatten mode` 后 1 秒 touch 源 mtime：

```
Flatten sub/big.bin: sub/big.bin changed during sync. Original: size=8388608, mtime=...43.145...
Current: size=8388608, mtime=...44.329...
Flatten complete: handled 1, copied 0, skipped 0, errors 1
FATAL: failed to handle 1 objects   exit 1
job: failed, total=1, copied=0, failed=1
```

目标已写入 8 MiB 文件但记为 failed（下一次失败重试会覆盖）；证明 `checkChange` 生效。
`--links`/`--inplace` 仍被 flatten 忽略。

### A.13 Run 10 — `--scan` / `--scan-single` 与目录条目修复（`0358fd7`）

- **修复前**（第一次运行，主前缀源 30 文件/dst 31 对象）：`--scan` 输出
  `Scan complete: 33 objects (matches: 30, differs: 0, missing: 3, extra: 1)`；
  明细里 missing 是 `dirA/`、`dirB/`、`""`（目录条目）；`--scan-single` 也是 33 objects。
- **修复后**（`0358fd7`）：
  - `--scan --db`：`Scan complete: 30 objects (matches: 30, differs: 0, missing: 0, extra: 1)`，
    job completed `total=30, copied=30`、detail matches30 + extra1。
  - `--scan-single --db`：`Single scan complete: 30 objects`。
- 扫描库实际名称：`scan_jobs.sync_jobs` / `scan_sync.objects_<jobid>`；
  `single_scan_jobs.sync_jobs` / `single_scan.scan_file_<timestamp>`。
- 目录条目默认跳过（与正常同步 `--dirs=false` 一致；`--dirs` 时仍计入）。

### A.14 Run 11 — `--delete-dst` 与 worker/db 拒绝

- 主前缀加入 `--delete-dst`（当时源 30、目标 31，多 `fileA05`）：
  `Found: 31, skipped: 30 (117.80 KiB), copied: 0, extra: 0, deleted: 1, failed: 0`，exit 0；
  目标对象 31→30、`fileA05` 不存在；job completed（total 31, skipped30, deleted1）。
- `--db ... --worker 127.0.0.1:19999`：`FATAL: --db cannot be combined with --worker/--manager: ...`，
  exit 1，job 数量不变（10→10，未产生新 job）。

### A.15 格式硬要求复测（2026-12-15）

| 场景 | 实际输出 |
|---|---|
| flags 放 SRC/DST 之后 | `FATAL: This command accept at most 2 arguments but got [...]`，exit 1 |
| SRC 无尾斜杠、DST 有 | `FATAL: SRC and DST should both end with path separator or not!`，exit 1 |
| 自建端点不加 `--no-https` | `ERROR ... http: server gave HTTP response to HTTPS client` → `FATAL: list ...`，exit 1 |
| 用 `--force` | `FATAL: flag provided but not defined: -force`，exit 1（只有 `--force-update`） |

### A.16 其他核对

1. **job 状态/时间**：所有成功的 run job=`completed` 且有 `end_time`；`src_updated`、失败、信号 run 均为 `failed` 且有 `end_time`。
2. **gate 表与 detail 表差异**：detail 的 `source_mtime`/`target_mtime` 正常同步模式为 NULL（仅 scan 模式填充）；
   gate `source_mtime` 有值（秒级 DATETIME）；`target_size` 仅在第二层 skip/源更新等情况有值，成功记录为 0。
3. `--db-record-status copied,skipped,failed` 不含 `extra`：源删后 extra 只在汇总/日志，不进明细；
   `src_updated` 与 `dst_missing` 绕过白名单，仍会进明细。
4. **scan job 计数**：`scan_jobs.sync_jobs` 的 `copied_objects` 实际写的是 matches 数（30），`deleted_objects` 写 missing 数；
   `--scan-single` 仍用 `sync_jobs` 的 total_objects。以 README 表结构/代码为准。
5. **`--check-all` 的 checked 计数重复问题已于 2026-12-24 修复**：历史 `checked: 32` 是复制对象被计数两次造成的；
   当前 `checked/checkedBytes` 按本轮成功完成校验的唯一对象计数，复制后复验仍执行但不重复累加。
6. **信号 job 计数完整性已于 2026-12-24 修复**：`EndJob(failed)` 现在带 `failed_objects/deleted_objects`，不再把它们写成 0；
   但信号读取的是 worker 停止前的时点快照，且不写 lost 明细。中断后最终验收应重跑并看新 job。
7. **exit 1 的 FATAL 路径**：main 捕获 Sync 错误并打印 FATAL；退出码是自动化唯一可靠信号。

---

## 附录 B：数据库与表结构

完整 DDL、字段含义、命名规则、status 取值速查、常用查询见
**[README 的「MySQL 数据表详解」](README.md#mysql-数据表详解)**。

速览：

| 库 | 表 | 生命周期 |
|----|----|----------|
| `sync_jobs` | `sync_jobs` | 每行一次同步运行 |
| `juicefs_sync` | `objects_<job_id>` | 每次运行新建 |
| `juicefs_gate` | `sync_records_v2_<md5(src\|dst)[:8]>` | 跨运行复用 |
| `scan_jobs` | `sync_jobs` | `--scan` 每次运行一行 |
| `scan_sync` | `objects_<job_id>` | `--scan` 每次运行新建 |
| `single_scan_jobs` | `sync_jobs` | `--scan-single` 每次运行一行 |
| `single_scan` | `scan_file_<timestamp>` | `--scan-single` 每次运行新建 |

### 本次测试的 gate 表名与基线（供复核）

- 主前缀：`juicefs_gate.sync_records_v2_4d28b9a0`
- 检查 `--check-all` 不改 gate：测试前后 `SELECT key,status,source_mtime,source_size,updated_at ORDER BY key`
  输出 sha256 均为 `1d59481f0e90a18ca6dc35f0cd85b195f1ba414e952f7e84efb399b7428e04b4`。
- checkpoint 测试（`ckpt/`）gate 表：`sync_records_v2_ba26a210`（a/c 都最终 success：a size 6, c size 7）。
