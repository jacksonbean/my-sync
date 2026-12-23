package db

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// IsPrivilegeError 判断错误是否属于「DB 账号权限不足」。
//
// 覆盖 MySQL 的两类权限错误：
//   - 1044 Access denied for user ... to database '...'（没有该库的 CREATE 等权限）
//   - 1142 <CMD> command denied to user ...（没有建表/写入等命令权限）
//
// 这类错误说明 --db 传进来的账号没法建库建表，属于**配置问题**，
// 调用方应当直接失败并提示用户修权限，而不是静默降级成"没有门卫也照跑"。
func IsPrivilegeError(err error) bool {
	if err == nil {
		return false
	}
	var me *mysqldriver.MySQLError
	if errors.As(err, &me) {
		return me.Number == 1044 || me.Number == 1142
	}
	return false
}

// mysqlGateService 是 DbGateService 的 MySQL 实现，使用原生 database/sql。
type mysqlGateService struct {
	db    *sql.DB
	table string
}

// NewMySQLGateService 创建 MySQL gate 服务。
// db: 已初始化的 *sql.DB 连接（复用 mysqlService 的连接）。
// table: gate 表名（由 ResolveGateTableName 生成）。
func NewMySQLGateService(db *sql.DB, table string) (DbGateService, error) {
	svc := &mysqlGateService{db: db, table: table}
	if err := svc.createTable(); err != nil {
		return nil, fmt.Errorf("create gate table %s: %w", table, err)
	}
	if err := svc.checkSchema(); err != nil {
		return nil, err
	}
	if err := svc.probeGateRead(); err != nil {
		return nil, err
	}
	if err := svc.probeGateWrite(); err != nil {
		return nil, err
	}
	return svc, nil
}

func (s *mysqlGateService) Close() error {
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

func (s *mysqlGateService) createTable() error {
	// ecs-sync 风格的自增主键 + key_hash 唯一索引：
	// 不对完整 key 建索引，兼容老版本 MySQL 767 字节的索引列上限（Error 1709）。
	// `key` 用 TEXT 而不是 VARCHAR(768)：对象 key 上限是 1024 字节，超长 key 会让
	// INSERT 报 Error 1406，而 gate 记录是按批写的，一条超长会连坐整批被丢弃
	// （门卫对长 key 永久失效，每次都退回目标端 Head）。唯一索引在 key_hash 上，
	// 所以 TEXT 不影响索引；老表需要 DROP 后重建才会生效。
	query := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS `+"`%s`"+` (
		id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
		key_hash CHAR(32) NOT NULL,
		`+"`key`"+` TEXT NOT NULL,
		source_mtime DATETIME NOT NULL,
		source_size BIGINT DEFAULT 0,
		target_size BIGINT DEFAULT 0,
		diff BOOLEAN DEFAULT FALSE,
		status VARCHAR(16) NOT NULL,
		error_msg TEXT,
		updated_at DATETIME NOT NULL,
		UNIQUE KEY uk_key_hash (key_hash),
		INDEX idx_gate (status, source_mtime)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, s.table)
	_, err := s.db.Exec(query)
	return err
}

// checkSchema 检测旧 schema 的表（以 `key` 为主键、没有 key_hash 列）。
// 不做自动迁移，提示手动 DROP 后由调用方回退到 no gate。
//
// 只读 information_schema 不足以判定：受限账号可能读不到元数据，
// 那会把刚建好的新表误判成旧 schema。所以读不到时再直接查一次 key_hash 列，
// 只有 MySQL 明确报 1054 Unknown column 才认定是旧 schema。
func (s *mysqlGateService) checkSchema() error {
	var col string
	infoErr := s.db.QueryRow(`SELECT COLUMN_NAME FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = 'key_hash'`, s.table).Scan(&col)
	if infoErr == nil {
		return nil
	}
	var keyHash string
	probeErr := s.db.QueryRow(fmt.Sprintf("SELECT key_hash FROM `%s` LIMIT 1", s.table)).Scan(&keyHash)
	return gateSchemaDecision(s.table, infoErr, probeErr)
}

func (s *mysqlGateService) GetRecord(key string) (*SyncRecordV2, error) {
	query := fmt.Sprintf("SELECT `key`, source_mtime, source_size, target_size, diff, status, error_msg, updated_at\n\t\tFROM `%s` WHERE key_hash = ?", s.table)
	row := s.db.QueryRow(query, KeyHash(key))
	return scanGateRecord(row)
}

func (s *mysqlGateService) GetRecords(keys []string) (map[string]*SyncRecordV2, error) {
	result := make(map[string]*SyncRecordV2, len(keys))
	const chunkSize = 500
	for i := 0; i < len(keys); i += chunkSize {
		end := i + chunkSize
		if end > len(keys) {
			end = len(keys)
		}
		chunk := keys[i:end]
		placeholders := make([]string, len(chunk))
		args := make([]interface{}, len(chunk))
		for j, k := range chunk {
			placeholders[j] = "?"
			args[j] = KeyHash(k)
		}
		query := fmt.Sprintf("SELECT `key`, source_mtime, source_size, target_size, diff, status, error_msg, updated_at\n\t\tFROM `%s` WHERE key_hash IN (%s)", s.table, strings.Join(placeholders, ","))
		rows, err := s.db.Query(query, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			rec, err := scanGateRecord(rows)
			if err != nil {
				rows.Close()
				return nil, err
			}
			result[rec.Key] = rec
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return result, nil
}

// rowScanner 抽象 *sql.Row 与 *sql.Rows 的 Scan，统一单查/批查的扫描逻辑。
type rowScanner interface {
	Scan(dest ...interface{}) error
}

func scanGateRecord(row rowScanner) (*SyncRecordV2, error) {
	var rec SyncRecordV2
	var diffInt int
	var errorMsg sql.NullString
	err := row.Scan(&rec.Key, &rec.SourceMtime, &rec.SourceSize, &rec.TargetSize, &diffInt, &rec.Status, &errorMsg, &rec.UpdatedAt)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	rec.Diff = diffInt != 0
	if errorMsg.Valid {
		rec.ErrorMsg = errorMsg.String
	}
	return &rec, nil
}

func (s *mysqlGateService) SaveRecord(rec *SyncRecordV2) error {
	rec.UpdatedAt = time.Now()
	return s.upsertOne(rec)
}

func (s *mysqlGateService) BatchSaveRecords(recs []*SyncRecordV2) error {
	if len(recs) == 0 {
		return nil
	}
	now := time.Now()
	for _, rec := range recs {
		rec.UpdatedAt = now
	}
	return s.upsertBatch(recs)
}

func (s *mysqlGateService) upsertOne(rec *SyncRecordV2) error {
	rec.NormalizeForStorage()
	query := fmt.Sprintf("INSERT INTO `%s` (key_hash, `key`, source_mtime, source_size, target_size, diff, status, error_msg, updated_at)\n\t\tVALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)\n\t\tON DUPLICATE KEY UPDATE\n\t\t\tsource_mtime = VALUES(source_mtime),\n\t\t\tsource_size = VALUES(source_size),\n\t\t\ttarget_size = VALUES(target_size),\n\t\t\tdiff = VALUES(diff),\n\t\t\tstatus = VALUES(status),\n\t\t\terror_msg = VALUES(error_msg),\n\t\t\tupdated_at = VALUES(updated_at)", s.table)
	_, err := s.db.Exec(query, KeyHash(rec.Key), rec.Key, rec.SourceMtime, rec.SourceSize, rec.TargetSize, boolToInt(rec.Diff), rec.Status, rec.ErrorMsg, rec.UpdatedAt)
	return err
}

func (s *mysqlGateService) upsertBatch(recs []*SyncRecordV2) error {
	const chunkSize = 500
	for i := 0; i < len(recs); i += chunkSize {
		end := i + chunkSize
		if end > len(recs) {
			end = len(recs)
		}
		batch := recs[i:end]
		if err := s.upsertChunk(batch); err != nil {
			return fmt.Errorf("batch upsert chunk %d-%d: %w", i, end, err)
		}
	}
	return nil
}

func (s *mysqlGateService) upsertChunk(recs []*SyncRecordV2) error {
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("INSERT INTO `%s` (key_hash, `key`, source_mtime, source_size, target_size, diff, status, error_msg, updated_at) VALUES ", s.table))
	args := make([]interface{}, 0, len(recs)*9)
	for j, rec := range recs {
		rec.NormalizeForStorage()
		if j > 0 {
			sb.WriteString(",")
		}
		sb.WriteString("(?, ?, ?, ?, ?, ?, ?, ?, ?)")
		args = append(args, KeyHash(rec.Key), rec.Key, rec.SourceMtime, rec.SourceSize, rec.TargetSize, boolToInt(rec.Diff), rec.Status, rec.ErrorMsg, rec.UpdatedAt)
	}
	sb.WriteString(` ON DUPLICATE KEY UPDATE
		source_mtime = VALUES(source_mtime),
		source_size = VALUES(source_size),
		target_size = VALUES(target_size),
		diff = VALUES(diff),
		status = VALUES(status),
		error_msg = VALUES(error_msg),
		updated_at = VALUES(updated_at)`)
	_, err := s.db.Exec(sb.String(), args...)
	return err
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// NewGateService 从 DSN 创建 DbGateService（仅 MySQL）。
// 独立创建数据库连接，不依赖现有的 AsyncDbService 连接。
//
// gate 数据存放在专用库 dbGate（juicefs_gate）里，**由本函数自己创建**：
// 用户既不需要预先建库，也不需要建表，--db URL 里的库名对 gate 不再有任何影响
// （明细表仍然走 juicefs_sync / sync_jobs 那套硬编码库）。
//
// dsn: 数据库连接字符串（如 mysql://user:pass@host:port[/db]）。
// table: gate 表名（由 ResolveGateTableName 生成）。
func NewGateService(dsn string, table string) (DbGateService, error) {
	cfg, err := ParseDbDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse gate dsn: %w", err)
	}
	if cfg.Driver != "mysql" {
		return nil, fmt.Errorf("unsupported gate db driver: %s", cfg.Driver)
	}
	params := mysqlConnParams

	// 第一步：连到服务器（不带库名），确保 gate 专用库可用。
	// 不能直接连库名——库不存在时 Ping 就会失败，用户就得先手工建库。
	// 账号没有 CREATE DATABASE 权限时不再直接失败：只要 juicefs_gate 已经存在
	// 且当前账号连得上，就打一条 WARNING 继续跑（见 ensureDatabase）。
	serverDSN := fmt.Sprintf("%s:%s@tcp(%s)/?%s", cfg.User, cfg.Pass, cfg.Host, params)
	dbDSN := fmt.Sprintf("%s:%s@tcp(%s)/%s?%s", cfg.User, cfg.Pass, cfg.Host, dbGate, params)
	srv, err := sql.Open("mysql", serverDSN)
	if err != nil {
		return nil, fmt.Errorf("open gate db server: %w", err)
	}
	if err := srv.Ping(); err != nil {
		srv.Close()
		return nil, fmt.Errorf("ping gate db server: %w", err)
	}
	if err := ensureDatabaseOnServer(srv, dbGate, dbDSN); err != nil {
		srv.Close()
		return nil, err
	}
	if err := srv.Close(); err != nil {
		return nil, fmt.Errorf("close gate db server conn: %w", err)
	}

	// 第二步：连到 gate 专用库，建表并校验 schema。
	db, err := sql.Open("mysql", dbDSN)
	if err != nil {
		return nil, fmt.Errorf("open gate db: %w", err)
	}
	// 对齐 ecs-sync 的连接池配置（Hikari maximumPoolSize=16）。
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("ping gate db: %w", err)
	}
	svc, err := NewMySQLGateService(db, table)
	if err != nil {
		// 建表/旧 schema 检测失败时关闭连接池，避免泄漏（调用方会回退 no gate）。
		db.Close()
		return nil, err
	}
	return svc, nil
}

// sqliteGateService 使用 SQLite 实现 DbGateService。
// 复用 SQLite 支持（go.mod 中已有 github.com/mattn/go-sqlite3）。
type sqliteGateService struct {
	db    *sql.DB
	table string
}

// NewSQLiteGateService 创建 SQLite gate 服务。
func NewSQLiteGateService(db *sql.DB, table string) (DbGateService, error) {
	svc := &sqliteGateService{db: db, table: table}
	if err := svc.createTable(); err != nil {
		return nil, fmt.Errorf("create sqlite gate table %s: %w", table, err)
	}
	return svc, nil
}

func (s *sqliteGateService) Close() error {
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

func (s *sqliteGateService) createTable() error {
	query := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
		"key" TEXT PRIMARY KEY,
		source_mtime DATETIME NOT NULL,
		source_size INTEGER DEFAULT 0,
		target_size INTEGER DEFAULT 0,
		diff INTEGER DEFAULT 0,
		status TEXT NOT NULL,
		error_msg TEXT,
		updated_at DATETIME NOT NULL
	)`, s.table)
	_, err := s.db.Exec(query)
	if err != nil {
		return err
	}
	// 创建索引
	idxQuery := fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_%s_gate ON %s (status, source_mtime)`, s.table, s.table)
	_, err = s.db.Exec(idxQuery)
	return err
}

func (s *sqliteGateService) GetRecord(key string) (*SyncRecordV2, error) {
	query := fmt.Sprintf("SELECT \"key\", source_mtime, source_size, target_size, diff, status, error_msg, updated_at\n\t\tFROM %s WHERE \"key\" = ?", s.table)
	row := s.db.QueryRow(query, key)
	return scanGateRecord(row)
}

func (s *sqliteGateService) GetRecords(keys []string) (map[string]*SyncRecordV2, error) {
	result := make(map[string]*SyncRecordV2, len(keys))
	const chunkSize = 500
	for i := 0; i < len(keys); i += chunkSize {
		end := i + chunkSize
		if end > len(keys) {
			end = len(keys)
		}
		chunk := keys[i:end]
		placeholders := make([]string, len(chunk))
		args := make([]interface{}, len(chunk))
		for j, k := range chunk {
			placeholders[j] = "?"
			args[j] = k
		}
		query := fmt.Sprintf("SELECT \"key\", source_mtime, source_size, target_size, diff, status, error_msg, updated_at\n\t\tFROM %s WHERE \"key\" IN (%s)", s.table, strings.Join(placeholders, ","))
		rows, err := s.db.Query(query, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			rec, err := scanGateRecord(rows)
			if err != nil {
				rows.Close()
				return nil, err
			}
			result[rec.Key] = rec
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return result, nil
}

func (s *sqliteGateService) SaveRecord(rec *SyncRecordV2) error {
	rec.UpdatedAt = time.Now()
	return s.upsertOne(rec)
}

func (s *sqliteGateService) BatchSaveRecords(recs []*SyncRecordV2) error {
	if len(recs) == 0 {
		return nil
	}
	now := time.Now()
	for _, rec := range recs {
		rec.UpdatedAt = now
	}
	return s.upsertBatch(recs)
}

func (s *sqliteGateService) upsertOne(rec *SyncRecordV2) error {
	rec.NormalizeForStorage()
	query := fmt.Sprintf(`INSERT INTO %s ("key", source_mtime, source_size, target_size, diff, status, error_msg, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT("key") DO UPDATE SET
			source_mtime = excluded.source_mtime,
			source_size = excluded.source_size,
			target_size = excluded.target_size,
			diff = excluded.diff,
			status = excluded.status,
			error_msg = excluded.error_msg,
			updated_at = excluded.updated_at`, s.table)
	_, err := s.db.Exec(query, rec.Key, rec.SourceMtime, rec.SourceSize, rec.TargetSize, boolToInt(rec.Diff), rec.Status, rec.ErrorMsg, rec.UpdatedAt)
	return err
}

func (s *sqliteGateService) upsertBatch(recs []*SyncRecordV2) error {
	const chunkSize = 500
	for i := 0; i < len(recs); i += chunkSize {
		end := i + chunkSize
		if end > len(recs) {
			end = len(recs)
		}
		batch := recs[i:end]
		if err := s.upsertChunk(batch); err != nil {
			return fmt.Errorf("sqlite batch upsert chunk %d-%d: %w", i, end, err)
		}
	}
	return nil
}

func (s *sqliteGateService) upsertChunk(recs []*SyncRecordV2) error {
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("INSERT INTO %s (\"key\", source_mtime, source_size, target_size, diff, status, error_msg, updated_at) VALUES ", s.table))
	args := make([]interface{}, 0, len(recs)*8)
	for j, rec := range recs {
		rec.NormalizeForStorage()
		if j > 0 {
			sb.WriteString(",")
		}
		sb.WriteString("(?, ?, ?, ?, ?, ?, ?, ?)")
		args = append(args, rec.Key, rec.SourceMtime, rec.SourceSize, rec.TargetSize, boolToInt(rec.Diff), rec.Status, rec.ErrorMsg, rec.UpdatedAt)
	}
	sb.WriteString(` ON CONFLICT("key") DO UPDATE SET
		source_mtime = excluded.source_mtime,
		source_size = excluded.source_size,
		target_size = excluded.target_size,
		diff = excluded.diff,
		status = excluded.status,
		error_msg = excluded.error_msg,
		updated_at = excluded.updated_at`)
	_, err := s.db.Exec(sb.String(), args...)
	return err
}
