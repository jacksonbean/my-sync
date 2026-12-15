package db

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// mockDbService 记录所有批次，用于验证 AsyncDbService 行为。
type mockDbService struct {
	mu      sync.Mutex
	records []ObjectRecord
}

func (m *mockDbService) StartJob(job JobInfo) error { return nil }
func (m *mockDbService) RecordObject(rec ObjectRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records = append(m.records, rec)
	return nil
}
func (m *mockDbService) RecordObjects(recs []ObjectRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records = append(m.records, recs...)
	return nil
}
func (m *mockDbService) EndJob(jobID string, job JobInfo) error { return nil }
func (m *mockDbService) Close() error                           { return nil }

// TestAsyncDbServiceUpdateJobProgressFallback 验证：
// 底层实现不支持原位更新（无 UpdateJobProgress 方法）时静默返回 nil，不误写 end_time。
func TestAsyncDbServiceUpdateJobProgressFallback(t *testing.T) {
	a := NewAsyncDbService(&mockDbService{})
	defer a.Close()
	if err := a.UpdateJobProgress("job1", JobInfo{ID: "job1", TotalObjects: 42}); err != nil {
		t.Fatalf("fallback UpdateJobProgress should return nil, got %v", err)
	}
}

func (m *mockDbService) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.records)
}

type failBatchDbService struct {
	mockDbService
}

func (m *failBatchDbService) RecordObjects(recs []ObjectRecord) error {
	return fmt.Errorf("simulated batch write failure")
}

// TestAsyncDbServiceCloseReportsDroppedRecords 验证审计明细写入连续失败并丢弃
// 记录时，Close 必须返回非 nil 错误，让调用方把 job 标 failed、退出码非 0。
func TestAsyncDbServiceCloseReportsDroppedRecords(t *testing.T) {
	a := NewAsyncDbService(&failBatchDbService{})
	a.mu.Lock()
	a.batch = append(a.batch, ObjectRecord{SourceKey: "a"}, ObjectRecord{SourceKey: "b"})
	a.mu.Unlock()
	// 连续 3 次 flush 失败后 AsyncDbService 丢弃当前 batch（2 条记录）。
	for i := 0; i < 3; i++ {
		a.flushBatch()
	}
	err := a.Close()
	if err == nil {
		t.Fatal("Close should report dropped audit records, got nil")
	}
	if !strings.Contains(err.Error(), "dropped 2 object record") {
		t.Fatalf("unexpected Close error: %v", err)
	}
}

// TestAsyncDbServiceFlushOnClose 验证 Close 会排空并刷出所有已入队记录。
func TestAsyncDbServiceFlushOnClose(t *testing.T) {
	mock := &mockDbService{}
	a := NewAsyncDbService(mock)

	const n = 1200 // 跨越多个 batch（batchSize=2000 时也在一个 batch 内，但会触发定时 flush）
	for i := 0; i < n; i++ {
		if err := a.RecordObject(ObjectRecord{SourceKey: fmt.Sprintf("key_%d", i)}); err != nil {
			t.Fatalf("RecordObject failed: %v", err)
		}
	}
	if err := a.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if got := mock.count(); got != n {
		t.Errorf("expected %d records flushed, got %d", n, got)
	}
	// Close 幂等
	if err := a.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
}

// TestAsyncDbServiceCloseWhileSending 回归测试：Close 与并发 RecordObject 共存时不能 panic。
// 原实现 Close 直接 close(ch)，并发发送会 panic: send on closed channel
// （如信号收尾在 worker 仍在运行时调用 Close 的场景）。
func TestAsyncDbServiceCloseWhileSending(t *testing.T) {
	mock := &mockDbService{}
	a := NewAsyncDbService(mock)

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 5000; i++ {
				// channel 满时返回错误是允许的（记录被丢弃），但不能 panic
				_ = a.RecordObject(ObjectRecord{SourceKey: fmt.Sprintf("g%d_key_%d", g, i)})
			}
		}(g)
	}

	time.Sleep(5 * time.Millisecond) // 确保 Close 与并发发送重叠
	if err := a.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	wg.Wait() // 若 sendSafe panic，测试进程直接崩溃失败

	// Close 后再发送不应 panic（记录被静默丢弃）
	_ = a.RecordObject(ObjectRecord{SourceKey: "after_close"})
}
