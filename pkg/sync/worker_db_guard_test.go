package sync

import (
	"math"
	"strings"
	"testing"

	"github.com/juicedata/juicefs/pkg/object"
)

func TestDbRejectedWithWorkersOrManager(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	for _, cfg := range []*Config{
		{Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64,
			DbDSN: "mysql://root@127.0.0.1:1/db", Workers: []string{"host1"}},
		{Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64,
			DbDSN: "mysql://root@127.0.0.1:1/db", Manager: "127.0.0.1:1234"},
	} {
		err := Sync(src, dst, cfg)
		if err == nil || !strings.Contains(err.Error(), "--worker/--manager") {
			t.Fatalf("--db with worker/manager should be rejected, got: %v", err)
		}
	}
}
