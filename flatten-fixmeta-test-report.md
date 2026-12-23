# --flatten / --fix-meta 集成测试报告

日期：2026-12-02
测试环境：macOS（本机直装服务，非 Docker）

> **历史测试报告，请勿作为当前操作手册**：本文记录的是 2026-12-02 当时的测试证据。
> `--fix-meta` 后续已从代码中移除，当前版本传入该参数会报 `flag provided but not defined` 并非 0 退出；
> 下文包含 `--fix-meta` 的命令与结果只代表历史版本，不能直接用于上线。当前行为以
> [README](README.md) 和 [交付指南](juicefs-sync-delivery-guide.md) 为准。

| 组件 | 版本/配置 |
|------|-----------|
| MySQL | 9.6.0，127.0.0.1:3307，独立 datadir（/tmp/nas_sim/mysql_data） |
| MinIO | 127.0.0.1:9000（模拟 COS），bucket：cosbucket / srcbucket / metadst |
| NAS 模拟 | 本地目录 file:///tmp/nas_sim/nas/FSD_D19_02/（多级目录 + .dat 文件） |
| 被测二进制 | 当前工作区 `go build`（含 --flatten / --fix-meta 改动） |

测试命令统一带 `--db mysql://root@127.0.0.1:3307/juicefs_sync`；
MinIO 为 HTTP，S3 URL 需加 `--no-https`。

## 一、--flatten 场景（NAS → MinIO，源 3 个多级目录文件）

| # | 场景 | 命令要点 | 结果 | 结论 |
|---|------|---------|------|------|
| 1 | 首次同步 | `--flatten` | copied 3, skipped 0 | 3 个文件全部落在桶根目录（`100/100022093000/xxx.dat` → `xxx.dat`）✓ |
| 2 | 二次同步无改动 | `--flatten` | copied 0, skipped 3 | 同 size 全部跳过，不重拷 ✓ |
| 3 | 源文件变大 | `--flatten` | copied 1 | size 变化触发重传，dst 内容更新 ✓ |
| 4a | 源同大小改内容 | `--flatten` | copied 0, skipped 3 | 默认模式只比 size，同大小改动跳过 ✓ |
| 4b | 源同大小改内容 | `--flatten -u` | copied 1 | `-u` 按 mtime：源比目标新 → 重传 ✓ |
| 4c | 紧接着再跑 `-u` | `--flatten -u` | copied 0, skipped 3 | 目标更新（上传时间晚于源 mtime）→ 跳过，保护目标端 ✓ |
| 5 | 源改动 + 已存在 | `--flatten --ignore-existing` | copied 0, skipped 3 | 存在即跳过，dst 保持旧内容 ✓ |
| 6 | 不同目录同名文件 | `--flatten`（300/dup.dat vs 400/dup.dat） | errors 1，退出码 1 | 冲突记 failed 且日志明确打出两个冲突路径；先到的对象保留不被覆盖 ✓ |

二次同步语义结论（用户关心的点）：
- 不带 `-u`：只比 **size**，同大小跳过（同大小改内容会漏）
- 带 `-u`：比 **mtime**（秒级），源新 → 重传；目标新或相等 → 跳过
- `--ignore-existing`：目标存在即跳过，优先级最高
- NAS→COS 场景 mtime 保留依赖目标端能力：文件系统目标保留源 mtime；S3/MinIO 目标 mtime 为上传时间，`-u` 语义依然正确（源修改时间晚于上次上传即重传）

## 二、MySQL 落库验证

job 汇总表 `sync_jobs.sync_jobs`（每次运行一行，计数与场景完全一致）：

```
id                                   status     total  copied  skipped  failed
...173340101692 (场景1)              completed  3      3       0        0
...173353328551 (场景2)              completed  3      0       3        0
...173353360380 (场景3)              completed  3      1       2        0
...173353414263 (场景4a)             completed  3      0       3        0
...173353463793 (场景4b)             completed  3      1       2        0
...173401746931 (场景6 冲突)         failed     5      2       2        1
...083806439340 (fix-meta)           completed  3      1       1        1
```

明细表 `juicefs_sync.objects_<job_id>`（source_key 为源完整路径，target_key 为扁平 key）：

```
source_key                            target_key            status   error_msg
100/100022093000/...0001A.dat         1000220930000001A.dat skipped
300/dup.dat                           dup.dat               failed   flatten conflict: "300/dup.dat" and "400/dup.dat" share the same basename "dup.dat"
```

## 三、--fix-meta 场景（MinIO → MinIO）

构造：src 对象 ContentType=application/x-custom + 用户 metadata owner=nas；
dst 同 key 对象 ContentType=application/octet-stream（模拟迁移后 metadata 丢失）。

| 对象 | 场景 | 结果 |
|------|------|------|
| dir1/meta1.dat | CT 不同 | **fixed**：dst CT 修复为 application/x-custom，metadata owner=nas 同步，数据内容不变 ✓ |
| dir1/same.txt | CT 相同 | skipped（DB 记 `matches`）✓ |
| dir1/missing.txt | dst 不存在 | 记 `missing`，ErrorMsg="file does not exist" ✓ |

运行输出：`Fix-meta complete: handled 3, fixed 1, skipped 1, errors 1`，
DB 明细状态为 `meta_fixed / matches / missing`，与预期完全一致。

## 四、测试过程中发现并修复的问题

1. **归并比对失效（严重）**：初版 --flatten 用 dst 包装器实现，但同步流水线 producer
   是 src/dst 双列表归并（要求同 key 空间同序），flatten 后两边 key 永不相等 →
   二次同步全量重拷、`--ignore-existing`/`-u` 失效。
   **修复**：--flatten 重构为独立 Head 驱动模式（逐对象 Head 目标端判重），
   语义与主管线对齐；复制走标准 copyData（重试/分片/metadata 保留）。
2. **copyData 全局依赖死锁**：`concurrent` channel 与 `copiedBytes` 在主管线
   后段才初始化，独立模式直接调用 copyData 会永久阻塞。
   **修复**：flattenOnly 入口自行初始化（同 InitForCopyData）。
3. **冲突无日志**：冲突原本只计数不打日志。**修复**：failed 时输出
   `Flatten <key>: flatten conflict: ...`，含两个冲突完整路径。
4. **MinIO 需要 `--no-https`**：S3 URL 默认 HTTPS，本地 MinIO 为 HTTP，
   需显式加 `--no-https`（使用注意，非缺陷）。

## 五、单元测试与回归

- `TestSyncFlatten`（pkg/sync）：7 个场景确定性断言（含 mtime 保留、-u 语义、冲突），`-race` 通过
- `TestFixMetaOnly*`（5 个）：fix-meta 全分支 + DB 记录 mock 断言，`-race` 通过
- `go vet` / `gofmt` 干净；`pkg/sync`、`pkg/sync/db`、`pkg/object` 全量测试通过

## 六、结论

--flatten 与 --fix-meta 在真实 MySQL + MinIO 环境下行为符合设计，
--db 记录完整准确，可用于 NAS → COS 的扁平化迁移。
推荐命令：

```bash
juicefs sync --flatten -u -p 50 --no-https \
  --db mysql://user:pass@host:3306/juicefs_sync \
  file:///mnt/nas/FSD_D19_02/ s3://AK:SK@cos-endpoint/bucket/
```

注意：同名冲突文件会以 failed 记录在日志和 DB（`error_msg` 含冲突双方路径），
迁移完成后按 `status='failed'` 查询补齐即可。

---

## 七、2026-12-04 复审更新（代码语义已变更）

第一~六节为 12-02 实测记录，保持原样。此后经过多轮代码复审与修复，
**重跑相同场景时结果会与上文不同**，差异如下：

### 语义变更

1. **fix-meta 的 `missing` 不再计入 failed**：目标端不存在的对象计入 job 汇总
   `deleted_objects`（与 `--scan` 一致），job 仍为 `completed`；只有 Get/Put/Head
   硬失败计入 `failed_objects`，并把 job 记为 `failed`、命令退出码非 0。
   按此，第三节场景重跑的汇总行为：
   `completed, total 3, copied 1, skipped 1, deleted 1, failed 0`，
   日志为 `Fix-meta complete: handled 3, fixed 1, skipped 1, missing 1, errors 0`，
   `missing` 明细的 ErrorMsg 为 `not found on destination`。
2. **Head 错误处理（两侧）**：源端/目标端 Head 的瞬时错误（限流/超时）自动重试
   最多 3 次（404 不重试）；重试耗尽记 `failed` 且不写目标端。此前存在两个
   已修复的缺陷：目标端 Head 失败会被误当"目标不存在"（flatten 下可能覆盖已有
   对象）；源端 Head 失败会用空元数据覆盖目标对象并误记 `meta_fixed`。
   源端无 Content-Type（如 `file://` 源）或对象列举后被删除，同样记 `failed`
   不改写。
3. **fix-meta 支持 `--dry`**：预览将修复的对象，不写目标端。
4. **flatten 支持 `--bwlimit` / `--traffic-control-url`**（此前静默失效）；
   互斥参数新增 `--scan-single` / `--start` / `--end` / `--checkpoint-file`。
5. **fix-meta / flatten 加 `--db` 时不再初始化 gate 表**（这两类模式不走列表
   归并，不产生 gate 记录）。
6. **源端列举中途失败**（翻页错误 / key 乱序）不再静默成功：命令报错退出，
   job 记 `failed`。

### 单元测试现状（22 个，`-race` 通过）

- flatten（6）：`TestSyncFlatten`、`TestFlattenOnlyListFailure`、
  `TestFlattenHeadThrottleDoesNotOverwrite`、`TestFlattenHeadPersistentFailureDoesNotOverwrite`、
  `TestFlattenOnlyLimit`、`TestFlattenOnlyMaxFailure`
- fix-meta（15）：`TestFixMetaOnly`、`TestFixMetaOnlyConcurrent`、`TestFixMetaOnlyDryRun`、
  `TestFixMetaOnlyHardFailure`、`TestFixMetaOnlyListFailure`、`TestFixMetaOnlyRecordsToDb`、
  `TestFixMetaOnlyDstWithoutMetadataPutter`、`TestSyncFixMetaMode`、
  `TestFixMetaHeadThrottleRecovers`、`TestFixMetaSrcHeadThrottleRecovers`、
  `TestFixMetaSrcUnreadableDoesNotOverwrite`、`TestFixMetaSrcWithoutMetadata`、
  `TestFixMetaOnlyLimit`、`TestFixMetaOnlyMaxFailure`、`TestFixMetaOnlyFilter`
- 公共 helper（1）：`TestHeadWithRetry`

### 复审遗留（2026-12-04 已全部修复）

- `--max-failure` / `--limit` 已在 fix-meta / flatten 下生效：limit 用与主管线
  一致的 CAS 领取（过滤后的对象才消耗额度）；max-failure 达到阈值后停止处理
  并返回错误（主管线是 os.Exit，独立模式改为返回 error，退出码同样非 0）
- `--enable-checkpoint` / `--files-from` 已加入两个模式的互斥报错
- fix-meta 已应用 `--include` / `--exclude` / `--min-size` 等过滤规则（filterKey）
- 注意：代码里直接构造 `Config` 调用时需显式设 `Limit: -1`（零值 0 的语义是
  "不处理任何对象"，CLI 默认 -1；`MaxSize` 同理需显式设 `math.MaxInt64`）
