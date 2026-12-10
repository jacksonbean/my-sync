package sync

import (
	"bytes"
	"math"
	"strings"
	"testing"

	"github.com/juicedata/juicefs/pkg/object"
)

// newMemPair 造一对内存存储，供 --gate 参数校验用例使用。
// 这些用例都在 Sync() 的门卫初始化阶段就返回，不会真的开始列举或复制。
func newMemPair(t *testing.T) (object.ObjectStorage, object.ObjectStorage) {
	t.Helper()
	src, err := object.CreateStorage("mem", "", "", "", "")
	if err != nil {
		t.Fatalf("create src: %s", err)
	}
	dst, err := object.CreateStorage("mem", "", "", "", "")
	if err != nil {
		t.Fatalf("create dst: %s", err)
	}
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("alpha"))); err != nil {
		t.Fatalf("put src: %s", err)
	}
	return src, dst
}

func baseGateCfg() *Config {
	return &Config{Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64}
}

// TestGateModeRejectsUnknownValue —— --gate 只接受 auto/on/off，写错必须在跑之前就失败，
// 不能被当成"默认 auto"悄悄放过（那正是我们要消灭的静默降级）。
func TestGateModeRejectsUnknownValue(t *testing.T) {
	src, dst := newMemPair(t)
	err := Sync(src, dst, &Config{
		Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64,
		GateMode: "bogus",
	})
	if err == nil {
		t.Fatalf("GateMode=bogus 应报错，实际 nil")
	}
	if !strings.Contains(err.Error(), "invalid --gate") {
		t.Errorf("错误信息应指明 --gate 非法，实际: %v", err)
	}
}

// TestGateModeOnRequiresDb —— on 是"必须有门卫"的硬要求，没有 --db 就没有门卫，
// 必须在跑之前失败，而不是降级成"没有门卫也照跑"。
func TestGateModeOnRequiresDb(t *testing.T) {
	src, dst := newMemPair(t)
	cfg := baseGateCfg()
	cfg.GateMode = "on"
	err := Sync(src, dst, cfg)
	if err == nil {
		t.Fatalf("GateMode=on 且无 --db 应报错，实际 nil")
	}
	if !strings.Contains(err.Error(), "requires --db") {
		t.Errorf("错误信息应说明 on 需要 --db，实际: %v", err)
	}
}

// TestGateModeOnRejectsInapplicableModes —— scan/scan-single/flatten 这几种模式结构上
// 不会产生 gate 记录，要求 on 时必须直接失败，不能"初始化一张空表然后假装有门卫"。
func TestGateModeOnRejectsInapplicableModes(t *testing.T) {
	for _, tc := range []struct {
		name string
		mut  func(*Config)
	}{
		{"scan", func(c *Config) { c.Scan = true }},
		{"scan-single", func(c *Config) { c.ScanSingle = true }},
		{"flatten", func(c *Config) { c.Flatten = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := newMemPair(t)
			cfg := baseGateCfg()
			// 端口 1 必然连不上：db 服务初始化只会 Errorf 后继续，不会掩盖门卫校验的报错。
			cfg.DbDSN = "mysql://root@127.0.0.1:1/gate_mode_test"
			cfg.GateMode = "on"
			tc.mut(cfg)
			err := Sync(src, dst, cfg)
			if err == nil {
				t.Fatalf("%s + --gate=on 应报错，实际 nil", tc.name)
			}
			if !strings.Contains(err.Error(), "not supported") {
				t.Errorf("%s: 错误信息应说明该模式不支持 gate，实际: %v", tc.name, err)
			}
		})
	}
}

// TestGateModeAcceptsAutoAndOff —— 空值/auto/off 都不应在门卫校验阶段报错。
// （DbDSN 留空 → 门卫本来就不适用，这几条只验证参数解析不会误伤。）
func TestGateModeAcceptsAutoAndOff(t *testing.T) {
	for _, mode := range []string{"", "auto", "AUTO", " off ", "on" /* 见下 */} {
		if mode == "on" {
			continue // on 无 --db 必然报错，由 TestGateModeOnRequiresDb 覆盖
		}
		t.Run(mode, func(t *testing.T) {
			src, dst := newMemPair(t)
			cfg := baseGateCfg()
			cfg.GateMode = mode
			if err := Sync(src, dst, cfg); err != nil {
				t.Fatalf("GateMode=%q 不应报错，实际: %v", mode, err)
			}
		})
	}
}
