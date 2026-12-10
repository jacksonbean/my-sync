package db

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
)

func mysqlErr(number uint16, msg string) error {
	return &mysqldriver.MySQLError{Number: number, Message: msg}
}

// TestEnsureDatabaseCreateOK 建库成功时不探测、不告警。
func TestEnsureDatabaseCreateOK(t *testing.T) {
	probed := 0
	err := ensureDatabase("juicefs_gate",
		func() error { return nil },
		func() error { probed++; return nil },
	)
	if err != nil {
		t.Fatalf("create 成功时不应报错, got %v", err)
	}
	if probed != 0 {
		t.Fatalf("create 成功时不该探测库是否可用, probed=%d", probed)
	}
}

// TestEnsureDatabaseNonPrivilegeError 建库失败但不是权限问题（服务器不可达等）→ 直接失败，不探测。
func TestEnsureDatabaseNonPrivilegeError(t *testing.T) {
	boom := errors.New("connection refused")
	probed := 0
	err := ensureDatabase("juicefs_gate",
		func() error { return boom },
		func() error { probed++; return nil },
	)
	if err == nil {
		t.Fatal("非权限类建库失败应当报错")
	}
	if !errors.Is(err, boom) {
		t.Fatalf("应当包装原始错误, got %v", err)
	}
	if probed != 0 {
		t.Fatalf("非权限错误不该走探测, probed=%d", probed)
	}
}

// TestEnsureDatabaseNoCreatePrivilegeButUsable 是本次需求的核心：
// 账号没有 CREATE DATABASE 权限，但库已存在且连得上 → 继续运行（返回 nil）。
func TestEnsureDatabaseNoCreatePrivilegeButUsable(t *testing.T) {
	for _, num := range []uint16{1044, 1142} {
		t.Run(fmt.Sprintf("errno_%d", num), func(t *testing.T) {
			probed := 0
			err := ensureDatabase("juicefs_gate",
				func() error { return mysqlErr(num, "Access denied") },
				func() error { probed++; return nil },
			)
			if err != nil {
				t.Fatalf("库已存在且可用时应当继续运行, got %v", err)
			}
			if probed != 1 {
				t.Fatalf("应当探测一次库是否可用, probed=%d", probed)
			}
		})
	}
}

// TestEnsureDatabaseNoCreatePrivilegeAndUnusable 建不了库、库也不可用（不存在或无权访问）→ 失败，
// 且返回值仍能被 IsPrivilegeError 识别，调用方才会按配置问题致命退出。
func TestEnsureDatabaseNoCreatePrivilegeAndUnusable(t *testing.T) {
	probed := 0
	err := ensureDatabase("juicefs_gate",
		func() error { return mysqlErr(1044, "Access denied for user 'u'@'h' to database 'juicefs_gate'") },
		func() error { probed++; return mysqlErr(1049, "Unknown database 'juicefs_gate'") },
	)
	if err == nil {
		t.Fatal("库不可用时必须报错")
	}
	if probed != 1 {
		t.Fatalf("应当探测一次, probed=%d", probed)
	}
	if !IsPrivilegeError(err) {
		t.Fatalf("返回值必须仍被识别为权限错误, got %v", err)
	}
	if !strings.Contains(err.Error(), "juicefs_gate") {
		t.Fatalf("错误信息应指出是哪个库, got %v", err)
	}
	if !strings.Contains(err.Error(), "Unknown database") {
		t.Fatalf("错误信息应带上探测失败的原因, got %v", err)
	}
}

// TestGateSchemaDecision 覆盖 checkSchema 的判定分支。
func TestGateSchemaDecision(t *testing.T) {
	oldSchema := "old schema"
	cases := []struct {
		name     string
		infoErr  error
		probeErr error
		wantNil  bool
		wantHas  string
	}{
		{"information_schema 直接看到 key_hash", nil, nil, true, ""},
		{"元数据读不到(权限) 但直接查列成功", mysqlErr(1142, "SELECT command denied"), nil, true, ""},
		{"元数据读不到(权限) 但表为空", mysqlErr(1142, "SELECT command denied"), sql.ErrNoRows, true, ""},
		{"元数据说没有 但直接查列成功(受限账号)", sql.ErrNoRows, nil, true, ""},
		{"元数据说没有 且列真的不存在 → 旧 schema", sql.ErrNoRows, mysqlErr(1054, "Unknown column 'key_hash'"), false, oldSchema},
		{"元数据读不到 且列真的不存在 → 旧 schema", mysqlErr(1142, "denied"), mysqlErr(1054, "Unknown column 'key_hash'"), false, oldSchema},
		{"元数据查询本身出了别的错", errors.New("connection reset"), nil, false, "connection reset"},
		{"探测被拒(无 SELECT 权限)", sql.ErrNoRows, mysqlErr(1142, "SELECT command denied"), false, "SELECT command denied"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := gateSchemaDecision("sync_records_v2_abcd1234", c.infoErr, c.probeErr)
			if c.wantNil {
				if err != nil {
					t.Fatalf("应当放行, got %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("应当报错")
			}
			if !strings.Contains(err.Error(), c.wantHas) {
				t.Fatalf("错误信息应包含 %q, got %v", c.wantHas, err)
			}
		})
	}
}

// TestIsUnknownColumnError 只有 1054 算「列不存在」。
func TestIsUnknownColumnError(t *testing.T) {
	if !IsUnknownColumnError(mysqlErr(1054, "Unknown column 'key_hash'")) {
		t.Fatal("1054 应当被识别")
	}
	if IsUnknownColumnError(mysqlErr(1142, "SELECT command denied")) {
		t.Fatal("1142 不该被识别成列不存在")
	}
	if IsUnknownColumnError(nil) {
		t.Fatal("nil 不该被识别")
	}
	if IsUnknownColumnError(errors.New("boom")) {
		t.Fatal("非 MySQL 错误不该被识别")
	}
}
