/*
 * JuiceFS, Copyright 2018 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package sync

// 本文件只放共享的测试替身：带 Content-Type / user metadata 的内存对象存储，
// 以及基于它的故障注入包装（Head 抖动、List 失败、Put 失败）。
// 这些替身被 flatten 与 headWithRetry 的测试共用。

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/utils"
)

// metaTestObj implements object.Object with content-type and metadata,
// which the built-in mem/file storages do not provide.
type metaTestObj struct {
	key         string
	size        int64
	mtime       time.Time
	contentType string
	metadata    map[string]string
}

func (o *metaTestObj) Key() string                 { return o.key }
func (o *metaTestObj) Size() int64                 { return o.size }
func (o *metaTestObj) Mtime() time.Time            { return o.mtime }
func (o *metaTestObj) IsDir() bool                 { return false }
func (o *metaTestObj) IsSymlink() bool             { return false }
func (o *metaTestObj) StorageClass() string        { return "" }
func (o *metaTestObj) Status() string              { return "" }
func (o *metaTestObj) ContentType() string         { return o.contentType }
func (o *metaTestObj) Metadata() map[string]string { return o.metadata }

type metaObj struct {
	data        []byte
	mtime       time.Time
	contentType string
	metadata    map[string]string
}

// metaMemStore is an in-memory ObjectStorage that preserves ContentType and
// user-defined metadata and implements object.MetadataPutter. It is safe for
// concurrent use. latency simulates per-request network RTT.
type metaMemStore struct {
	object.DefaultObjectStorage
	mu      sync.RWMutex
	name    string
	latency time.Duration
	objects map[string]*metaObj
}

func newMetaMemStore(name string) *metaMemStore {
	return &metaMemStore{name: name, objects: make(map[string]*metaObj)}
}

func (m *metaMemStore) String() string { return "metamem://" + m.name }

func (m *metaMemStore) simulateRTT() {
	if m.latency > 0 {
		time.Sleep(m.latency)
	}
}

func (m *metaMemStore) Head(ctx context.Context, key string) (object.Object, error) {
	m.simulateRTT()
	m.mu.RLock()
	defer m.mu.RUnlock()
	o, ok := m.objects[key]
	if !ok {
		return nil, os.ErrNotExist
	}
	return &metaTestObj{
		key:         key,
		size:        int64(len(o.data)),
		mtime:       o.mtime,
		contentType: o.contentType,
		metadata:    o.metadata,
	}, nil
}

func (m *metaMemStore) Get(ctx context.Context, key string, off, limit int64, getters ...object.AttrGetter) (io.ReadCloser, error) {
	m.simulateRTT()
	m.mu.RLock()
	defer m.mu.RUnlock()
	o, ok := m.objects[key]
	if !ok {
		return nil, os.ErrNotExist
	}
	data := o.data
	if off > int64(len(data)) {
		off = int64(len(data))
	}
	data = data[off:]
	if limit > 0 && limit < int64(len(data)) {
		data = data[:limit]
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func (m *metaMemStore) Put(ctx context.Context, key string, in io.Reader, getters ...object.AttrGetter) error {
	return m.PutWithMeta(ctx, key, in, object.ObjectMeta{})
}

func (m *metaMemStore) PutWithMeta(ctx context.Context, key string, in io.Reader, meta object.ObjectMeta, getters ...object.AttrGetter) error {
	m.simulateRTT()
	data, err := io.ReadAll(in)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = &metaObj{data: data, mtime: time.Now(), contentType: meta.ContentType, metadata: meta.Metadata}
	return nil
}

func (m *metaMemStore) Delete(ctx context.Context, key string, getters ...object.AttrGetter) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
	return nil
}

func (m *metaMemStore) ListAll(ctx context.Context, prefix, marker string, followLink bool) (<-chan object.Object, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	keys := make([]string, 0, len(m.objects))
	for k := range m.objects {
		if strings.HasPrefix(k, prefix) && k > marker {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	objs := make([]object.Object, 0, len(keys))
	for _, k := range keys {
		o := m.objects[k]
		objs = append(objs, &metaTestObj{
			key:         k,
			size:        int64(len(o.data)),
			mtime:       o.mtime,
			contentType: o.contentType,
			metadata:    o.metadata,
		})
	}
	ch := make(chan object.Object)
	go func() {
		defer close(ch)
		for _, o := range objs {
			select {
			case ch <- o:
			case <-ctx.Done():
				return
			}
		}
	}()
	return ch, nil
}

func (m *metaMemStore) put(t *testing.T, key, data, contentType string, metadata map[string]string) {
	t.Helper()
	err := m.PutWithMeta(ctx, key, bytes.NewReader([]byte(data)), object.ObjectMeta{
		ContentType: contentType,
		Metadata:    metadata,
	})
	if err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
}

func getData(t *testing.T, store object.ObjectStorage, key string) string {
	t.Helper()
	r, err := store.Get(ctx, key, 0, -1)
	if err != nil {
		t.Fatalf("Get %s: %v", key, err)
	}
	defer r.Close()
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	return string(data)
}

// flakyHeadStore makes the first failures[key] Head calls for each key fail,
// later ones succeed. headCalls counts all Head invocations (to assert
// NotFound is not retried).
type flakyHeadStore struct {
	*metaMemStore
	mu        sync.Mutex
	failures  map[string]int
	headCalls map[string]int
}

func newFlakyHeadStore(m *metaMemStore) *flakyHeadStore {
	return &flakyHeadStore{
		metaMemStore: m,
		failures:     make(map[string]int),
		headCalls:    make(map[string]int),
	}
}

func (f *flakyHeadStore) Head(ctx context.Context, key string) (object.Object, error) {
	f.mu.Lock()
	f.headCalls[key]++
	if n := f.failures[key]; n > 0 {
		f.failures[key] = n - 1
		f.mu.Unlock()
		return nil, fmt.Errorf("429 SlowDown: reduce your request rate")
	}
	f.mu.Unlock()
	return f.metaMemStore.Head(ctx, key)
}

func (f *flakyHeadStore) headCount(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.headCalls[key]
}

func TestHeadWithRetry(t *testing.T) {
	dst := newMetaMemStore("dst")
	dst.put(t, "exists.txt", "abc", "text/plain", nil)
	flaky := newFlakyHeadStore(dst)

	// not-found is definitive: reported as notExists with a single Head call
	obj, notExists, err := headWithRetry(flaky, "missing.txt")
	if err != nil || !notExists || obj != nil {
		t.Fatalf("expect notExists, got obj=%v notExists=%v err=%v", obj, notExists, err)
	}
	if n := flaky.headCount("missing.txt"); n != 1 {
		t.Fatalf("expect NotFound not retried (1 head call), got %d", n)
	}

	// transient throttling recovers on the second attempt
	flaky.failures["exists.txt"] = 1
	obj, notExists, err = headWithRetry(flaky, "exists.txt")
	if err != nil || notExists || obj == nil {
		t.Fatalf("expect recovery after 429, got obj=%v notExists=%v err=%v", obj, notExists, err)
	}
	if n := flaky.headCount("exists.txt"); n != 2 {
		t.Fatalf("expect 2 head calls after one 429, got %d", n)
	}
}

// failingListStore simulates a listing that breaks mid-way:
// ListAll reports ErrNotSUP so listAll falls back to paginated List, and the
// second List call fails (listAll then sends a nil sentinel and closes).
type failingListStore struct {
	*metaMemStore
	listCalls int
}

func (f *failingListStore) ListAll(ctx context.Context, prefix, marker string, followLink bool) (<-chan object.Object, error) {
	return nil, utils.ErrNotSUP
}

func (f *failingListStore) List(ctx context.Context, prefix, startAfter, token, delimiter string, limit int64, followLink bool) ([]object.Object, bool, string, error) {
	f.listCalls++
	if f.listCalls == 1 {
		return []object.Object{
			&metaTestObj{key: "a/one.dat", size: 3, mtime: time.Now()},
			&metaTestObj{key: "a/two.dat", size: 3, mtime: time.Now()},
		}, true, "", nil
	}
	return nil, false, "", fmt.Errorf("simulated list failure")
}

// errPutStore simulates a destination whose Put always fails.
type errPutStore struct {
	*metaMemStore
}

func (e *errPutStore) Put(ctx context.Context, key string, in io.Reader, getters ...object.AttrGetter) error {
	// EACCES is non-retryable in shouldRetry, so copyData's try(3) gives up
	// without backoff and tests stay fast.
	return fmt.Errorf("simulated put failure: %w", syscall.EACCES)
}

func (e *errPutStore) PutWithMeta(ctx context.Context, key string, in io.Reader, meta object.ObjectMeta, getters ...object.AttrGetter) error {
	return fmt.Errorf("simulated put failure: %w", syscall.EACCES)
}
