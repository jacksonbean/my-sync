package db

import (
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

const (
	dbSyncJobs       = "sync_jobs"
	dbSyncData       = "juicefs_sync"
	dbScanJobs       = "scan_jobs"
	dbScanData       = "scan_sync"
	dbSingleScanJobs = "single_scan_jobs"
	dbSingleScan     = "single_scan"
	// dbGate 是双层门卫专用的库。gate 表由程序自己创建在这个库里，
	// 用户不需要预先建库建表，也不依赖 --db URL 里的库名。
	dbGate = "juicefs_gate"
)

// GateDatabase 返回双层门卫使用的库名。gate 表都建在这个库里。
func GateDatabase() string { return dbGate }

// mysqlService implements DbService backed by MySQL with separate databases for jobs and data.
type mysqlService struct {
	db           *sql.DB
	host         string
	user         string
	pass         string
	isScan       bool
	isSingleScan bool
	objectsTable string // per-job table name, set by StartJob
	mu           sync.Mutex
}

// NewMySQLService creates a new MySQL-backed DbService.
func NewMySQLService(cfg *DbConfig, isScan, isSingleScan bool) (DbService, error) {
	dsn := fmt.Sprintf("%s:%s@tcp(%s)/?%s", cfg.User, cfg.Pass, cfg.Host, mysqlConnParams)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(10)
	db.SetConnMaxLifetime(5 * time.Minute)

	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("mysql ping failed: %w", err)
	}

	svc := &mysqlService{db: db, host: cfg.Host, user: cfg.User, pass: cfg.Pass, isScan: isScan, isSingleScan: isSingleScan}
	if err := svc.createDatabases(); err != nil {
		db.Close()
		return nil, err
	}
	return svc, nil
}

func (s *mysqlService) createDatabases() error {
	// Only create the databases we actually need
	dbs := []string{s.jobsDB(), s.dataDB()}
	seen := map[string]bool{}
	for _, name := range dbs {
		if seen[name] {
			continue
		}
		seen[name] = true
		// 账号没有建库权限时，只要库已存在且当前账号连得上就继续，并打一条 WARNING；
		// 库不存在或账号无权访问才失败（见 ensureDatabase）。
		probeDSN := fmt.Sprintf("%s:%s@tcp(%s)/%s?%s", s.user, s.pass, s.host, name, mysqlConnParams)
		if err := ensureDatabaseOnServer(s.db, name, probeDSN); err != nil {
			return err
		}
	}
	return nil
}

func (s *mysqlService) jobsDB() string {
	if s.isSingleScan {
		return dbSingleScanJobs
	}
	if s.isScan {
		return dbScanJobs
	}
	return dbSyncJobs
}

func (s *mysqlService) dataDB() string {
	if s.isSingleScan {
		return dbSingleScan
	}
	if s.isScan {
		return dbScanData
	}
	return dbSyncData
}

func (s *mysqlService) createJobsTable() error {
	sql := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS `+"`%s`"+`.`+"`sync_jobs`"+` (
		id VARCHAR(128) PRIMARY KEY,
		src_url TEXT NOT NULL,
		dst_url TEXT NOT NULL,
		start_time DATETIME,
		end_time DATETIME,
		total_objects BIGINT DEFAULT 0,
		copied_objects BIGINT DEFAULT 0,
		skipped_objects BIGINT DEFAULT 0,
		failed_objects BIGINT DEFAULT 0,
		deleted_objects BIGINT DEFAULT 0,
		total_bytes BIGINT DEFAULT 0,
		status VARCHAR(16) DEFAULT 'running'
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, s.jobsDB())
	_, err := s.db.Exec(sql)
	return err
}

// nilIfZeroTime returns nil for zero time so MySQL stores NULL instead of '0001-01-01'.
func nilIfZeroTime(t time.Time) interface{} {
	if t.IsZero() {
		return nil
	}
	return t
}

func (s *mysqlService) createSingleScanTable(tableName string) error {
	tableName = strings.ReplaceAll(tableName, "-", "_")
	tableName = strings.ReplaceAll(tableName, ".", "_")
	sql := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS `+"`%s`"+`.`+"`%s`"+` (
		id BIGINT AUTO_INCREMENT PRIMARY KEY,
		source_key VARCHAR(2048) NOT NULL,
		size BIGINT DEFAULT 0,
		storage_class VARCHAR(64),
		source_mtime DATETIME
	) ENGINE=InnoDB AUTO_INCREMENT=1 DEFAULT CHARSET=utf8mb4`, s.dataDB(), tableName)
	_, err := s.db.Exec(sql)
	if err != nil {
		return err
	}
	return nil
}

func (s *mysqlService) createObjectsTable(tableName string) error {
	tableName = strings.ReplaceAll(tableName, "-", "_")
	tableName = strings.ReplaceAll(tableName, ".", "_")
	sql := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS `+"`%s`"+`.`+"`%s`"+` (
		id BIGINT AUTO_INCREMENT PRIMARY KEY,
		source_key VARCHAR(2048) NOT NULL,
		target_key VARCHAR(2048),
		size BIGINT DEFAULT 0,
		storage_class VARCHAR(64),
		status VARCHAR(16) NOT NULL,
		error_msg TEXT,
		source_mtime DATETIME,
		target_mtime DATETIME,
		start_time DATETIME,
		end_time DATETIME,
		INDEX idx_status (status)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, s.dataDB(), tableName)
	_, err := s.db.Exec(sql)
	return err
}

func (s *mysqlService) StartJob(job JobInfo) error {
	// Single scan: also insert a job record into sync_jobs for history
	if s.isSingleScan {
		if err := s.createJobsTable(); err != nil {
			return fmt.Errorf("create jobs table: %w", err)
		}
		// Insert into scan_jobs so it appears in history (separate from sync)
		jobsSQL := fmt.Sprintf(`INSERT INTO `+"`%s`"+`.`+"`sync_jobs`"+`
			(id, src_url, dst_url, start_time, end_time, total_objects, copied_objects, skipped_objects, failed_objects, deleted_objects, total_bytes, status)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, s.jobsDB())
		var endTime interface{}
		if job.EndTime.IsZero() {
			endTime = nil
		} else {
			endTime = job.EndTime
		}
		if _, err := s.db.Exec(jobsSQL,
			job.ID, job.SrcURL, job.DstURL, job.StartTime, endTime,
			job.TotalObjects, job.CopiedObjects, job.SkippedObjects, job.FailedObjects, job.DeletedObjects, job.TotalBytes,
			string(job.Status)); err != nil {
			return fmt.Errorf("insert job record: %w", err)
		}

		tableName := "scan_" + strings.ReplaceAll(strings.ReplaceAll(job.ID, "-", "_"), ".", "_")
		if err := s.createSingleScanTable(tableName); err != nil {
			return fmt.Errorf("create scan table %s: %w", tableName, err)
		}
		s.mu.Lock()
		s.objectsTable = tableName
		s.mu.Unlock()
		return nil
	}

	if err := s.createJobsTable(); err != nil {
		return fmt.Errorf("create jobs table: %w", err)
	}

	jobsSQL := fmt.Sprintf(`INSERT INTO `+"`%s`"+`.`+"`sync_jobs`"+`
		(id, src_url, dst_url, start_time, end_time, total_objects, copied_objects, skipped_objects, failed_objects, deleted_objects, total_bytes, status)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, s.jobsDB())
	var endTime interface{}
	if job.EndTime.IsZero() {
		endTime = nil
	} else {
		endTime = job.EndTime
	}
	if _, err := s.db.Exec(jobsSQL,
		job.ID, job.SrcURL, job.DstURL, job.StartTime, endTime,
		job.TotalObjects, job.CopiedObjects, job.SkippedObjects, job.FailedObjects, job.DeletedObjects, job.TotalBytes,
		string(job.Status)); err != nil {
		return err
	}

	tableName := "objects_" + strings.ReplaceAll(strings.ReplaceAll(job.ID, "-", "_"), ".", "_")
	if err := s.createObjectsTable(tableName); err != nil {
		return fmt.Errorf("create objects table %s: %w", tableName, err)
	}
	s.mu.Lock()
	s.objectsTable = tableName
	s.mu.Unlock()
	return nil
}

func (s *mysqlService) RecordObject(rec ObjectRecord) error {
	s.mu.Lock()
	table := s.objectsTable
	s.mu.Unlock()
	if table == "" {
		return fmt.Errorf("no active job")
	}

	// Single scan: simplified schema (key, size, storage_class, source_mtime)
	if s.isSingleScan {
		objectsSQL := fmt.Sprintf(`INSERT INTO `+"`%s`"+`.`+"`%s`"+`
			(source_key, size, storage_class, source_mtime)
			VALUES (?, ?, ?, ?)`, s.dataDB(), table)
		_, err := s.db.Exec(objectsSQL,
			rec.SourceKey, rec.Size, rec.StorageClass, nilIfZeroTime(rec.SourceMtime))
		return err
	}

	objectsSQL := fmt.Sprintf(`INSERT INTO `+"`%s`"+`.`+"`%s`"+`
		(source_key, target_key, size, storage_class, status, error_msg, source_mtime, target_mtime, start_time, end_time)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, s.dataDB(), table)
	_, err := s.db.Exec(objectsSQL,
		rec.SourceKey, rec.TargetKey, rec.Size,
		rec.StorageClass, string(rec.Status), rec.ErrorMsg,
		nilIfZeroTime(rec.SourceMtime), nilIfZeroTime(rec.TargetMtime),
		rec.StartTime, rec.EndTime)
	return err
}

// RecordObjects performs a multi-row batch INSERT for multiple object records.
func (s *mysqlService) RecordObjects(recs []ObjectRecord) error {
	if len(recs) == 0 {
		return nil
	}
	s.mu.Lock()
	table := s.objectsTable
	s.mu.Unlock()
	if table == "" {
		return fmt.Errorf("no active job")
	}

	if s.isSingleScan {
		return s.recordObjectsSingleScan(recs, table)
	}
	return s.recordObjectsSync(recs, table)
}

func (s *mysqlService) recordObjectsSingleScan(recs []ObjectRecord, table string) error {
	const chunkSize = 500
	// Put all chunks in a single transaction so that a retry of the whole batch
	// by AsyncDbService cannot insert duplicate rows.
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("begin tx for single scan: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			tx.Rollback()
		}
	}()

	for i := 0; i < len(recs); i += chunkSize {
		end := i + chunkSize
		if end > len(recs) {
			end = len(recs)
		}
		batch := recs[i:end]

		var sb strings.Builder
		sb.WriteString(fmt.Sprintf("INSERT INTO `%s`.`%s` (source_key, size, storage_class, source_mtime) VALUES ", s.dataDB(), table))
		args := make([]interface{}, 0, len(batch)*4)
		for j, rec := range batch {
			if j > 0 {
				sb.WriteString(",")
			}
			sb.WriteString("(?, ?, ?, ?)")
			args = append(args, rec.SourceKey, rec.Size, rec.StorageClass, nilIfZeroTime(rec.SourceMtime))
		}
		if _, err := tx.Exec(sb.String(), args...); err != nil {
			return fmt.Errorf("batch insert single scan: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit single scan batch: %w", err)
	}
	committed = true
	return nil
}

func (s *mysqlService) recordObjectsSync(recs []ObjectRecord, table string) error {
	const chunkSize = 500
	// Wrap all chunks in one transaction so AsyncDbService retries stay idempotent.
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("begin tx for sync: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			tx.Rollback()
		}
	}()

	for i := 0; i < len(recs); i += chunkSize {
		end := i + chunkSize
		if end > len(recs) {
			end = len(recs)
		}
		batch := recs[i:end]

		var sb strings.Builder
		sb.WriteString(fmt.Sprintf("INSERT INTO `%s`.`%s` (source_key, target_key, size, storage_class, status, error_msg, source_mtime, target_mtime, start_time, end_time) VALUES ", s.dataDB(), table))
		args := make([]interface{}, 0, len(batch)*10)
		for j, rec := range batch {
			if j > 0 {
				sb.WriteString(",")
			}
			sb.WriteString("(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
			args = append(args, rec.SourceKey, rec.TargetKey, rec.Size,
				rec.StorageClass, string(rec.Status), rec.ErrorMsg,
				nilIfZeroTime(rec.SourceMtime), nilIfZeroTime(rec.TargetMtime),
				rec.StartTime, rec.EndTime)
		}
		if _, err := tx.Exec(sb.String(), args...); err != nil {
			return fmt.Errorf("batch insert sync: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit sync batch: %w", err)
	}
	committed = true
	return nil
}

func (s *mysqlService) EndJob(jobID string, job JobInfo) error {
	sql := fmt.Sprintf(`UPDATE `+"`%s`"+`.`+"`sync_jobs`"+` SET status = ?, end_time = ?, total_objects = ?, copied_objects = ?, skipped_objects = ?, failed_objects = ?, deleted_objects = ?, total_bytes = ? WHERE id = ?`, s.jobsDB())
	_, err := s.db.Exec(sql, string(job.Status), job.EndTime,
		job.TotalObjects, job.CopiedObjects, job.SkippedObjects,
		job.FailedObjects, job.DeletedObjects, job.TotalBytes, jobID)
	return err
}

// UpdateJobProgress updates only the counters of a running job,
// leaving status and end_time untouched (for live progress queries).
func (s *mysqlService) UpdateJobProgress(jobID string, job JobInfo) error {
	sql := fmt.Sprintf(`UPDATE `+"`%s`"+`.`+"`sync_jobs`"+` SET total_objects = ?, copied_objects = ?, skipped_objects = ?, failed_objects = ?, deleted_objects = ?, total_bytes = ? WHERE id = ?`, s.jobsDB())
	_, err := s.db.Exec(sql, job.TotalObjects, job.CopiedObjects, job.SkippedObjects,
		job.FailedObjects, job.DeletedObjects, job.TotalBytes, jobID)
	return err
}

func (s *mysqlService) Close() error {
	return s.db.Close()
}

var _ DbService = (*mysqlService)(nil)
var _ DbService = (*AsyncDbService)(nil)
