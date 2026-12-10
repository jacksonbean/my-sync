package db

import (
	"database/sql"
	"errors"
	"fmt"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// mysqlConnParams 是所有自建 MySQL 连接共用的 DSN 参数。
// 放在一处，避免服务器级连接和带库名连接在参数上悄悄分叉。
const mysqlConnParams = "charset=utf8mb4&parseTime=True&loc=Local&interpolateParams=true"

// IsUnknownColumnError 判断错误是否是 MySQL 1054 Unknown column。
func IsUnknownColumnError(err error) bool {
	if err == nil {
		return false
	}
	var me *mysqldriver.MySQLError
	if errors.As(err, &me) {
		return me.Number == 1054
	}
	return false
}

// ensureDatabase 确保 name 这个库可用，并把「账号没有建库权限」这件事显式打印出来。
//
// 正常路径：CREATE DATABASE IF NOT EXISTS 成功，什么都不做。
//
// 降级路径：账号没有 CREATE DATABASE 权限（MySQL 1044/1142）时，**不直接失败** ——
// 只要这个库已经存在、并且当前账号连得上（带库名的连接能 Ping 通），就继续运行，
// 同时打一条 WARNING。理由：受限账号（只有建表 + 表数据权限）在托管/加固过的
// MySQL 上很常见，让它跑起来比逼用户去申请建库权限更实用；但必须让用户看见，
// 否则库哪天被删掉就会变成一条看不懂的失败。
//
// 致命路径：建库失败且这个库对当前账号**也不可用**（库不存在 1049 / 无权访问 1044），
// 返回包装了原始权限错误的错误，调用方据此判定为配置问题并直接退出。
//
// create / probe 以函数注入，便于在不依赖真实 MySQL 的情况下覆盖全部决策分支。
func ensureDatabase(name string, create func() error, probe func() error) error {
	err := create()
	if err == nil {
		return nil
	}
	if !IsPrivilegeError(err) {
		// 不是权限问题（服务器不可达、磁盘满等），照旧按失败处理。
		return fmt.Errorf("create database %s: %w", name, err)
	}
	probeErr := probe()
	if probeErr != nil {
		// 建不了库，库也不可用：只能靠授权或手工建库解决。
		// %w 挂在原始权限错误上，让 IsPrivilegeError 对返回值依然成立。
		return fmt.Errorf("cannot create database %s (%v) and this account cannot use it either (%v); "+
			"grant the CREATE privilege on `%s` or pre-create it: %w", name, err, probeErr, name, err)
	}
	logger.Warnf("The DB account is not allowed to create database %q (%v) — continuing because %q already exists and this account can use it. "+
		"Pre-create it yourself if it is ever dropped.", name, err, name)
	return nil
}

// ensureDatabaseOnServer 是 ensureDatabase 的真实接线：
// create 走服务器级连接（不带库名），probe 走带库名的独立连接。
func ensureDatabaseOnServer(srv *sql.DB, name, probeDSN string) error {
	return ensureDatabase(name,
		func() error {
			_, err := srv.Exec(fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", name))
			return err
		},
		func() error { return pingDatabase(probeDSN) },
	)
}

// pingDatabase 用带库名的 DSN 探测「库存在且当前账号可访问」。
// 库不存在时 MySQL 在握手阶段就报错（1049），无权访问则报 1044 —— 两者都算不可用。
func pingDatabase(dsn string) error {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	db.SetConnMaxLifetime(time.Minute)
	return db.Ping()
}

// gateSchemaDecision 根据两次探测的结论决定 gate 表的 schema 是否可用。
//
// infoErr  来自 information_schema.COLUMNS 的 key_hash 查询；
// probeErr 来自直接 `SELECT key_hash FROM t LIMIT 1` 的兜底探测。
//
// 只有 information_schema 明确说「有这一列」时才直接放行：读不到元数据
// （受限账号常见）会把刚建好的新表误判成旧 schema，所以必须用直接查列来区分
// 「真的是旧 schema」与「只是读不到元数据」。
func gateSchemaDecision(table string, infoErr, probeErr error) error {
	if infoErr == nil {
		return nil
	}
	if !errors.Is(infoErr, sql.ErrNoRows) && !IsPrivilegeError(infoErr) {
		return infoErr
	}
	// 列存在时：查到行（nil）或表为空（ErrNoRows）都算通过。
	if probeErr == nil || errors.Is(probeErr, sql.ErrNoRows) {
		return nil
	}
	if IsUnknownColumnError(probeErr) {
		return fmt.Errorf("gate table %s uses the old schema (primary key on `key`), please DROP TABLE `%s` and re-run", table, table)
	}
	return probeErr
}

// gateWriteProbeKey 是写权限探测用的哨兵 key。
// 以 \x00 开头，真实对象 key 不可能长这样；探测在事务里做完就回滚，不会留行。
const gateWriteProbeKey = "\x00juicefs-gate-write-probe"

// probeGateWrite 在事务里写一行哨兵记录再回滚，确认账号对 gate 表有写权限。
//
// gate 的写入是异步的：账号没有 INSERT/UPDATE 权限时，要等到收尾才表现为
// "Gate records: 0 saved, N dropped"，用户看到的仍是一次"成功"的同步。
// 这里把写权限缺失提前到启动期，变成一条明确的失败。
//
// 探测语句必须与生产写路径（upsertOne / upsertBatch）**形状一致**，都带
// ON DUPLICATE KEY UPDATE：MySQL 对 INSERT ... ON DUPLICATE KEY UPDATE 的授权检查是
// 静态的，即使本次不命中重复键，也要求对被 UPDATE 的列有 UPDATE 权限。
// 只探纯 INSERT 会漏判「有 INSERT、没有 UPDATE」的账号——探测通过、运行正常，
// 但每次 BatchSaveRecords 在 flush 时报 1142 丢整批，gate 表永远是空的。
func (s *mysqlGateService) probeGateWrite() error {
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("begin gate write probe: %w", err)
	}
	defer tx.Rollback()
	now := time.Now()
	query := fmt.Sprintf("INSERT INTO `%s` (key_hash, `key`, source_mtime, source_size, target_size, diff, status, error_msg, updated_at)\n\t\tVALUES (?, ?, ?, 0, 0, 0, ?, '', ?)\n\t\tON DUPLICATE KEY UPDATE\n\t\t\tsource_mtime = VALUES(source_mtime),\n\t\t\tsource_size = VALUES(source_size),\n\t\t\ttarget_size = VALUES(target_size),\n\t\t\tdiff = VALUES(diff),\n\t\t\tstatus = VALUES(status),\n\t\t\terror_msg = VALUES(error_msg),\n\t\t\tupdated_at = VALUES(updated_at)", s.table)
	if _, err := tx.Exec(query, KeyHash(gateWriteProbeKey), gateWriteProbeKey, now, string(StatusCopied), now); err != nil {
		return fmt.Errorf("write probe on gate table %s: %w", s.table, err)
	}
	return nil
}

// probeGateRead 确认账号能真正 SELECT gate 表。
//
// checkSchema() 在 information_schema 可读时会直接返回（不碰真实表），所以缺 SELECT
// 权限的账号能一路通过启动期校验：日志打印 "Two-layer gate enabled"，运行期
// prefetchGateRecords 的 GetRecords 每批报 1142 后降级为 recs=nil，第一层永远
// 返回 GateMissing——门卫 100% 空转、效果等同 --gate=off，但日志说的是"已启用"。
// 这里把读权限缺失也提前到启动期。
func (s *mysqlGateService) probeGateRead() error {
	var keyHash string
	query := fmt.Sprintf("SELECT key_hash FROM `%s` LIMIT 1", s.table)
	if err := s.db.QueryRow(query).Scan(&keyHash); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read probe on gate table %s: %w", s.table, err)
	}
	return nil
}
