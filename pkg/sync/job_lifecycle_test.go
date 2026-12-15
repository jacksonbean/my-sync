package sync

import (
	"math"
	"os"
	"sync"
	"testing"

	sync_db "github.com/juicedata/juicefs/pkg/sync/db"
)

type endJobTrackingDB struct {
	mockDbServiceForSync
	mu        sync.Mutex
	endStatus sync_db.JobStatus
	endCalls  int
}

func (m *endJobTrackingDB) EndJob(jobID string, job sync_db.JobInfo) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.endStatus = job.Status
	m.endCalls++
	return nil
}

// TestScanSingleErrorFinalizesJobFailed 验证 scan-single 在 listing 失败时也会
// 关闭异步明细队列并把 job 标为 failed（修复前直接 early return，job 停在空状态）。
func TestScanSingleErrorFinalizesJobFailed(t *testing.T) {
	os.Args = []string{}
	db := &endJobTrackingDB{}
	syncDbService = sync_db.NewAsyncDbService(db)
	syncDbJobID = "scan-single-error-job"
	defer func() { syncDbService = nil }()

	src := &failingListStore{metaMemStore: newMetaMemStore("scan-single-error-src")}
	cfg := &Config{Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64, Quiet: true}
	if err := scanSingle(src, cfg); err == nil {
		t.Fatal("scanSingle should fail on listing error")
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.endCalls != 1 || db.endStatus != sync_db.JobFailed {
		t.Fatalf("EndJob calls/status = %d/%q, want 1/%q", db.endCalls, db.endStatus, sync_db.JobFailed)
	}
}
