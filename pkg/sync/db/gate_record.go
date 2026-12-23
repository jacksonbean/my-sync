package db

import (
	"crypto/md5"
	"fmt"
	"time"
)

// SyncRecordV2 是简化版双层门卫需要的记录结构。
// 相比现有 ObjectRecord，只保留"是否成功同步过 + 当时源端的 mtime/size"，
// 不记录完整的传输/校验中间状态，因为 JuiceFS sync 目前没有在 DB 中写中间状态。
// 新增 Diff 字段：标记目标端存在且大小与源不一致的情况，仅在 status="skipped" 时有意义。
//   - 当 status="skipped" 且 Diff=true 时：目标端存在，且目标大小 ≠ 源大小（被第二层门卫跳过保护）。
//   - 当 status="skipped" 且 Diff=false 时：目标端存在，且目标大小 = 源大小（被第二层门卫跳过保护）。
//   - 其他 status 时 Diff 无意义，保持默认 false。
//
// 建表参考（MySQL，ecs-sync 风格的自增主键 + key_hash 唯一索引）：
//
//	CREATE TABLE IF NOT EXISTS sync_records_v2 (
//	  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
//	  key_hash CHAR(32) NOT NULL,
//	  key TEXT NOT NULL,                   -- 对象 key 上限 1024 字节，不能用 VARCHAR(768)
//	  source_mtime DATETIME NOT NULL,          -- 为兼容老 MySQL 不保留毫秒
//	  source_size BIGINT DEFAULT 0,
//	  target_size BIGINT DEFAULT 0,
//	  diff BOOLEAN DEFAULT FALSE,
//	  status VARCHAR(16) NOT NULL,
//	  error_msg TEXT,
//	  updated_at DATETIME NOT NULL,
//	  UNIQUE KEY uk_key_hash (key_hash),
//	  INDEX idx_gate (status, source_mtime)
//	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
//
// 为什么用 key_hash 而不是直接给 key 上索引：老版本 MySQL（InnoDB 行格式为
// REDUNDANT/COMPACT，如 MySQL ≤5.6 / MariaDB ≤10.1）索引列上限 767 字节，
// utf8mb4 的 VARCHAR(768) 当索引需要 3072 字节，会报 Error 1709。
// key_hash 是定长 32 字节的 MD5 hex，任何版本都能建唯一索引，
// 同时承担①按键快速查询 ②ON DUPLICATE KEY UPDATE 去重触发的职责。
type SyncRecordV2 struct {
	Key         string    // 对象 key
	SourceMtime time.Time // 上次成功同步时源端的 mtime
	SourceSize  int64     // 上次成功同步时源端的 size（辅助字段，不参与决策）
	TargetSize  int64     // 最近一次发现目标端存在时目标端的大小（诊断字段）
	Diff        bool      // 目标端存在且大小与源不一致（默认 false，仅 skip 时可能为 true）
	Status      string    // "success" | "failed" | "skipped"
	ErrorMsg    string    // 失败原因（可选）
	UpdatedAt   time.Time // 本记录更新时间
}

func (SyncRecordV2) TableName() string {
	return "sync_records_v2"
}

// NormalizeForStorage 把 source_mtime 截断到整秒再落库。
//
// source_mtime 列是 DATETIME（无小数秒）。MySQL 写入带小数秒的值时会**四舍五入**
// 而不是截断：11:43:29.676 会被存成 11:43:30，而 firstGate 是按「截断到秒」比较的，
// 于是这类对象永远判为「mtime 变了」——第一层快速门卫对本地文件系统（亚秒 mtime）
// 永远命中不了，每轮增量都退化成全量目标端 Head，gate 行还会被改写成 skipped。
// 写库前统一截断，保证库里的基线与 firstGate 的比较口径一致。
func (r *SyncRecordV2) NormalizeForStorage() {
	if r == nil {
		return
	}
	r.SourceMtime = r.SourceMtime.Truncate(time.Second)
}

// KeyHash 返回对象 key 的 MD5 hex（32 字节定长），作为表中的 key_hash 列值。
// 查询与写入都必须通过它，而不是直接对 key 建索引（兼容老版本 MySQL 的 767 字节索引上限）。
func KeyHash(key string) string {
	sum := md5.Sum([]byte(key))
	return fmt.Sprintf("%x", sum)
}

// GateResult 是第一层门卫的返回决策。
type GateResult int

const (
	GateSkip           GateResult = iota // 第一层直接跳过，不进第二层
	GateNeedSecondGate                   // 第一层放行，需要第二层目标端 Head 确认
	GateMissing                          // DB 记录缺失（等同于 NeedSecondGate，语义上更明确）
	// GateSrcUpdated: 源端 mtime 与 gate 记录一致、但 size 变了。
	// 说明源端内容被"保留 mtime"的方式覆盖过（cp -p / rsync -t / touch -r / 原地改写），
	// 目标端仍是旧副本。不自动覆盖——目标端可能已被应用改写，判错就是静默毁数据——
	// 只记录 src_updated，让用户/应用自己决定是否用 --files-from + --force-update 补。
	GateSrcUpdated
)

// GateStatusSrcUpdated 是写入 gate 表 status 列的取值，表示"源端已更新、目标端未同步"。
// 必须与 firstGate 的状态白名单保持一致，否则这些对象每轮运行都会被放行到第二层，
// 第一层快速路径对它们永久失效。
const GateStatusSrcUpdated = "src_updated"

// DbGateService 是第一层门卫的数据层接口。
// 使用原生 database/sql，不引入 gorm。
// 实现方需要负责 CREATE TABLE 和连接池管理。
type DbGateService interface {
	// GetRecord 查询单条记录；不存在时返回 nil, nil。
	GetRecord(key string) (*SyncRecordV2, error)

	// GetRecords 批量查询记录（一次 IN 查询替代多次单查）。
	// 返回 map 中只包含存在的记录；key 为原始对象 key。
	GetRecords(keys []string) (map[string]*SyncRecordV2, error)

	// SaveRecord 保存或更新单条记录（UPSERT）。
	SaveRecord(rec *SyncRecordV2) error

	// BatchSaveRecords 批量写入，用于 sync 过程中缓冲刷盘。
	// 建议实现为 INSERT ... ON DUPLICATE KEY UPDATE（MySQL）或 REPLACE INTO（SQLite）。
	BatchSaveRecords(recs []*SyncRecordV2) error

	// Close 释放底层连接池。由 NewGateService 独立创建连接时应当调用；
	// 当复用外部 *sql.DB 构造时（如 NewMySQLGateService/NewSQLiteGateService 接收已存在的
	// 连接），调用方需自行决定是否关闭共享连接，此方法仅在独立连接场景下安全关闭。
	Close() error
}

// -------------------- gate 表名解析 --------------------
// mysqlGateService / sqliteGateService 的具体实现在 gate_service.go。
// 使用原生 database/sql，不引入 gorm。

// ResolveGateTableName 解析 gate 表名。
// 表名完全由源端与目标端决定：sync_records_v2_ + md5(src|dst)[:8]。
// 同一对 src/dst 的多次运行必然落在同一张表上，因此增量跳过记录天然跨运行复用；
// 不同的 src/dst 组合各自一张表，不会互相污染。
func ResolveGateTableName(src, dst string) string {
	h := md5.New()
	fmt.Fprintf(h, "%s|%s", src, dst)
	hash := fmt.Sprintf("%x", h.Sum(nil))[:8]
	return "sync_records_v2_" + hash
}
