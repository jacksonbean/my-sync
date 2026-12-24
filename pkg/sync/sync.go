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

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"net/http"
	"os"
	"path"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode"

	"github.com/juicedata/juicefs/pkg/object"
	sync_db "github.com/juicedata/juicefs/pkg/sync/db"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/juju/ratelimit"
	"github.com/mattn/go-isatty"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/vimeo/go-util/crc32combine"
)

// The max number of key per listing request
const (
	maxResults                   = 1000
	defaultPartSize              = 5 << 20
	bufferSize                   = 32 << 10
	maxBlock                     = defaultPartSize * 2
	multipartCheckpointThreshold = 4 << 30
	// 保留原值，兼容旧 checkpoint 中已持久化的任务标记。
	markDeleteDst = -2
	markChecksum  = -4
)

var (
	handled                 *utils.Bar
	pending                 *utils.Bar
	copied, copiedBytes     *utils.Bar
	checked, checkedBytes   *utils.Bar
	skipped, skippedBytes   *utils.Bar
	excluded, excludedBytes *utils.Bar
	extra, extraBytes       *utils.Bar
	deleted, failed         *utils.Bar
	listedPrefix            *utils.Bar
	concurrent              chan int
	limiter                 atomic.Pointer[mixedLimiter]
	totalHandled            atomic.Int64

	// 双层门卫全局变量（由 Sync() 初始化，produce/worker 使用）
	gateSvc sync_db.DbGateService
	gateBuf *GateRecordBuffer

	// dbRecordStatusSet 控制哪些对象状态会被写入 --db 明细表。
	// 由 Sync() 根据 config.DbRecordStatus 初始化。
	dbRecordStatusSet map[sync_db.ObjectStatus]struct{}
)

type mixedLimiter struct {
	global *globalLimit
	local  *ratelimit.Bucket
}

// currentLimiter 原子读取当前运行的带宽限速器。上一次 Sync 遗留的下载 goroutine
// 可能还在读它，所以读写都必须走 atomic.Pointer，不能直接赋值。
func currentLimiter() *mixedLimiter {
	return limiter.Load()
}

func (l *mixedLimiter) Wait(count int64) {
	if l.local != nil {
		l.local.Wait(count)
	}
	if l.global != nil {
		l.global.wait(count)
	}
}

type globalLimit struct {
	sync.Mutex
	balance int64
	due     time.Time
	need    int64
	waiters []*sync.Cond

	address string
}
type req struct {
	// Positive numbers indicate a request, negative numbers indicate a payback.
	Bytes int64 `json:"bytes"`
}

type resp struct {
	Granted int64 `json:"granted"` // bytes
	Expired int64 `json:"expired"` // Millisecond
}

func (l *globalLimit) request(ask int64) (int64, int64, error) {
	r := req{Bytes: ask}
	data, err := json.Marshal(r)
	if err != nil {
		return 0, 0, err
	}
	result, err := http.Post(l.address, "application/json", bytes.NewReader(data))
	if err != nil || result.StatusCode != http.StatusOK {
		var status string
		if result != nil {
			status = http.StatusText(result.StatusCode)
		}
		logger.Errorf("request traffic control %s failed: %s, http status: %s", l.address, err, status)
		return 0, 0, err
	}
	defer result.Body.Close()
	content, err := io.ReadAll(result.Body)
	if err != nil {
		return 0, 0, err
	}
	res := resp{}
	if err := json.Unmarshal(content, &res); err != nil {
		return 0, 0, err
	}
	return res.Granted, res.Expired, nil
}

func (l *globalLimit) wait(bytes int64) {
	l.Lock()
	defer l.Unlock()
	if bytes <= 0 || l.balance >= bytes && len(l.waiters) == 0 {
		l.balance -= bytes
		return
	}
	l.need += bytes

	var me = sync.NewCond(l)
	l.waiters = append(l.waiters, me)
	for l.waiters[0] != me {
		me.Wait()
	}

	if l.balance < bytes {
		// request credit for other waiters together
		ask := l.need - l.balance
		if ask >= bytes*10 {
			// don't wait for too long
			ask = bytes * 10
		}
		l.Unlock()
		granted, expire, err := l.request(ask)
		l.Lock()
		if err == nil {
			l.balance += granted
			l.due = time.Now().Add(time.Millisecond * time.Duration(expire))
			logger.Debugf("grant %d from %s until %s", granted, l.address, l.due)
		}
	}

	l.balance -= bytes
	l.need -= bytes
	l.waiters = l.waiters[1:]
	if len(l.waiters) > 0 {
		l.waiters[0].Signal()
	}
}

func (l *globalLimit) checkBalance() {
	now := time.Now()
	l.Lock()
	if l.balance > 0 && l.need == 0 && l.due.Before(now) {
		payback := l.balance
		if payback > 1<<30 {
			payback = 1 << 30
		}
		l.balance -= payback
		l.Unlock()
		_, _, _ = l.request(-payback)
	} else {
		l.Unlock()
	}
}

var crcTable = crc32.MakeTable(crc32.Castagnoli)
var logger = utils.GetLogger("juicefs")
var ctx = context.Background()
var preserveMeta bool
var transformMeta bool
var syncDbService *sync_db.AsyncDbService
var syncDbJobID string

// scannedKeys 记录已扫描（incrTotal）但尚未被 skip 或 worker 处理完的对象 key，
// 用于在同步结束时定位 lost 对象。正常情况下所有 key 都会被及时清除。
// 为避免亿级同步时内存无界增长，最多跟踪 scannedKeysLimit 个 key（方案 A 上限开关）：
// 超过上限后不再新增记录（Delete 仍正常执行），lost 诊断退化为"列前 N 个候选 key"。
var scannedKeys sync.Map
var scannedKeysCount int64

// dstMissingCount 统计"gate 表说上次同步成功、但目标端对象已不存在"的对象数。
// 这些对象不会被自动补复制（目标端的删除可能是业务上主动的），只以
// StatusDstMissing 落明细表；收尾时 Warnf 汇总，让这件事一定可见。
// 由 Sync() 开头重置。
var dstMissingCount int64

// gateDiffSkipCount 统计"被第二层门卫跳过、且目标端大小与源不一致"的对象数。
// 第二层只比 mtime（dst.mtime >= src.mtime 就跳过，保护目标端被外部改写的新数据），
// 所以被跳过的对象里混着两类：目标端只是被 touch 过（内容没变），以及目标端内容
// 已经和源分叉。后者会以 diff=1 写进 gate 表，但 DB 里看不见；这里计数并保留少量
// 样本，收尾统一 Warnf 汇总——nohup 后台跑完也能直接从日志里看出有几个分叉对象。
// 由 Sync() 开头重置。
var gateDiffSkipCount int64

// gateDiffSkipSamples 保存前 gateDiffSampleLimit 个分叉对象的诊断信息，
// 避免海量分叉时把日志刷爆；完整清单在 gate 表里（WHERE diff=1）。
var (
	gateDiffSkipMu      sync.Mutex
	gateDiffSkipSamples []string
)

// gateDiffSampleLimit 是收尾明细里最多列出的分叉对象数。
const gateDiffSampleLimit = 20

// gateSrcUpdatedCount 统计"第一层门卫发现源端 mtime 未变但 size 变了"的对象数。
// 这批对象源端内容被"保留 mtime"的方式覆盖过（cp -p / rsync -t / touch -r /
// 原地改写），目标端仍是旧副本。**不自动覆盖**——目标端可能已被应用改写，判错就是
// 静默毁数据——只写 gate 表 status='src_updated' + 明细表，并让退出码非 0，
// 由用户/应用决定是否用 --files-from + --force-update 补。
// 由 Sync() 开头重置。
var gateSrcUpdatedCount int64

// gateSrcUpdatedSamples 保存前 gateDiffSampleLimit 个 src_updated 对象的诊断信息，
// 避免海量命中时把日志刷爆；完整清单在 gate 表里（WHERE status='src_updated'）。
var (
	gateSrcUpdatedMu      sync.Mutex
	gateSrcUpdatedSamples []string
)

// gateFastSkipCount 统计"走了第一层快速路径（mtime+size 均未变 → GateSkip）"的对象数。
// 这些对象本次**没有**验证内容一致性：mtime+size 双一致时，listing 层面没有任何
// 信号能区分内容变没变（同长度原地改写就查不出来）。这个数字以前完全不可见，
// 收尾打出来是为了让用户知道快速路径到底跳过了多少、其中有多少未经验证。
// 由 Sync() 开头重置。
var gateFastSkipCount int64

// recordGateSrcUpdated 记录一个"源端 mtime 未变但 size 变了"的对象。
func recordGateSrcUpdated(key string, oldSize, newSize int64) {
	atomic.AddInt64(&gateSrcUpdatedCount, 1)
	gateSrcUpdatedMu.Lock()
	if len(gateSrcUpdatedSamples) < gateDiffSampleLimit {
		if oldSize == newSize {
			gateSrcUpdatedSamples = append(gateSrcUpdatedSamples,
				fmt.Sprintf("%s (src size returned to baseline %d B; previous src_updated still unresolved)", key, newSize))
		} else {
			gateSrcUpdatedSamples = append(gateSrcUpdatedSamples,
				fmt.Sprintf("%s (src %d B -> %d B)", key, oldSize, newSize))
		}
	}
	gateSrcUpdatedMu.Unlock()
}

// recordGateDiffSkip 记录一个"被第二层门卫跳过、且目标端大小与源不一致"的对象。
// 分叉判定与 gate.RecordSkip 的 diff 完全一致：targetSize 为 0 时不算分叉
// （部分后端的 listing 对未知大小报 0，误判成"大小不一致"会污染告警）。
func recordGateDiffSkip(key string, srcSize, dstSize int64) {
	atomic.AddInt64(&gateDiffSkipCount, 1)
	gateDiffSkipMu.Lock()
	if len(gateDiffSkipSamples) < gateDiffSampleLimit {
		gateDiffSkipSamples = append(gateDiffSkipSamples,
			fmt.Sprintf("%s (src %d B, dst %d B)", key, srcSize, dstSize))
	}
	gateDiffSkipMu.Unlock()
}

// scannedKeysLimit 是 lost 诊断跟踪的 key 数量上限。
// 每 key 约 120-200 字节，100 万条封顶约 120-200MB 内存。
const scannedKeysLimit = 1_000_000

func trackScannedKey(key string) {
	if atomic.LoadInt64(&scannedKeysCount) >= scannedKeysLimit {
		return
	}
	if _, loaded := scannedKeys.LoadOrStore(key, struct{}{}); !loaded {
		atomic.AddInt64(&scannedKeysCount, 1)
	}
}

func untrackScannedKey(key string) {
	if _, loaded := scannedKeys.LoadAndDelete(key); loaded {
		atomic.AddInt64(&scannedKeysCount, -1)
	}
}

// maskStorageURL replaces credentials in a storage URL with *** for safe logging.
func maskStorageURL(s fmt.Stringer) string {
	u := s.String()
	if idx := strings.Index(u, "://"); idx > 0 {
		// Between :// and the next @ is the credentials part
		if atIdx := strings.Index(u[idx+3:], "@"); atIdx >= 0 {
			return u[:idx+3] + "***:***@" + u[idx+3+atIdx+1:]
		}
	}
	return u
}

var outputCSV *csv.Writer
var outputCSVFile *os.File

// csvWriteErr remembers the first CSV write error. scan/scan-single 以前完全忽略
// csv.Writer.Write 的返回值，磁盘写满时会留下截断的 --output 文件却 exit 0。
var csvWriteErr error

// writeCSV writes one record to the CSV output (if any) and remembers the first error.
func writeCSV(rec ...string) {
	if outputCSV == nil || csvWriteErr != nil {
		return
	}
	if err := outputCSV.Write(rec); err != nil {
		csvWriteErr = err
	}
}

// csvError flushes the CSV writer (csv.Writer 内部带 bufio，写错误要到 Flush 才暴露)
// 并返回首个写错误，供 scan 模式在收尾时把「截断的 CSV + exit 0」变成失败。
func csvError() error {
	if outputCSV != nil {
		outputCSV.Flush()
		if err := outputCSV.Error(); err != nil && csvWriteErr == nil {
			csvWriteErr = err
		}
	}
	if csvWriteErr == nil {
		return nil
	}
	return fmt.Errorf("failed to write CSV output: %w", csvWriteErr)
}

func incrTotal(n int64) {
	totalHandled.Add(n)
}

func incrHandled(n int) {
	old := totalHandled.Swap(0)
	handled.IncrTotal(old)
	handled.IncrBy(n)
}

type chksumReader struct {
	io.Reader
	chksum uint32
	cal    bool
}

func (r *chksumReader) Read(p []byte) (n int, err error) {
	n, err = r.Reader.Read(p)
	if r.cal {
		r.chksum = crc32.Update(r.chksum, crcTable, p[:n])
	}
	return
}

type chksumWithSz struct {
	chksum uint32
	size   int64
}

// human readable bytes size
func formatSize(bytes int64) string {
	units := [7]string{" ", "K", "M", "G", "T", "P", "E"}
	if bytes < 1024 {
		return fmt.Sprintf("%v B", bytes)
	}
	z := 0
	v := float64(bytes)
	for v > 1024.0 {
		z++
		v /= 1024.0
	}
	return fmt.Sprintf("%.2f %siB", v, units[z])
}

func listAll(lctx context.Context, store object.ObjectStorage, prefix, start, end string, followLink, includeStart bool) (<-chan object.Object, error) {
	startTime := time.Now()
	logger.Debugf("Iterating objects from %s with prefix %s start %q", store, prefix, start)

	// Buffer 3 pages to smooth List-to-List latency jitter without wasting memory.
	// For billion-scale syncs the real bottleneck is the produce side (destination
	// Head calls), which the two-layer gate system addresses.
	out := make(chan object.Object, maxResults*3)

	// As the result of object storage's List method doesn't include the marker key,
	// we try List the marker key separately.
	startEmitted := false
	if includeStart && start != "" && strings.HasPrefix(start, prefix) {
		if obj, err := store.Head(lctx, start); err == nil {
			logger.Debugf("Found start key: %s from %s in %s", start, store, time.Since(startTime))
			out <- obj
			startEmitted = true
		}
	}

	if ch, err := store.ListAll(lctx, prefix, start, followLink); err == nil {
		go func() {
			defer close(out)
			for obj := range ch {
				if obj != nil && end != "" && obj.Key() > end {
					break
				}
				select {
				case out <- obj:
				case <-lctx.Done():
					return
				}
			}
		}()
		return out, nil
	} else if !errors.Is(err, utils.ErrNotSUP) {
		return nil, err
	}

	marker := start
	logger.Debugf("Listing objects from %s marker %q", store, marker)

	objs, hasMore, nextToken, err := store.List(lctx, prefix, marker, "", "", maxResults, followLink)
	if errors.Is(err, utils.ErrNotSUP) {
		// 不能直接返回新的 channel：上面 Head(start) 得到的 start 对象已经放进 out，
		// 直接 return 会把它丢掉；另外 ListAllWithDelimiter 对带 "/" 的 start 也会
		// 自己列出 start，需要去重。统一把 fallback 流泵回 out：
		//   - start 已经由 Head 放入 out，或 includeStart=false 时，fallback 里的
		//     start 必须跳过（否则重复 / checkpoint 续跑会重处理 start）；
		//   - 其余对象按序送入 out，保持原 channel 语义。
		ch, err := object.ListAllWithDelimiter(lctx, store, prefix, start, end, followLink)
		if err != nil {
			return nil, err
		}
		go func() {
			defer close(out)
			for obj := range ch {
				if obj == nil {
					select {
					case out <- nil:
					case <-lctx.Done():
					}
					return
				}
				key := obj.Key()
				if start != "" && ((key == start && (startEmitted || !includeStart)) || key < start) {
					continue
				}
				if end != "" && key > end {
					break
				}
				select {
				case out <- obj:
				case <-lctx.Done():
					return
				}
			}
		}()
		return out, nil
	}
	if err != nil {
		logger.Errorf("Can't list %s: %s", store, err.Error())
		return nil, err
	}
	logger.Debugf("Found %d object from %s in %s", len(objs), store, time.Since(startTime))
	go func() {
		defer close(out)
		lastkey := ""
		first := true
	END:
		for {
			for _, obj := range objs {
				key := obj.Key()
				if !first && key <= lastkey {
					logger.Errorf("The keys are out of order: marker %q, last %q current %q", marker, lastkey, key)
					select {
					case out <- nil:
					case <-lctx.Done():
						return
					}
					break END
				}
				if end != "" && key > end {
					break END
				}
				lastkey = key
				select {
				case out <- obj:
				case <-lctx.Done():
					return
				}
				first = false
			}
			if !hasMore {
				break
			}

			marker = lastkey
			startTime = time.Now()
			logger.Debugf("Continue listing objects from %s marker %q", store, marker)
			var nextToken2 string
			objs, hasMore, nextToken2, err = store.List(lctx, prefix, marker, nextToken, "", maxResults, followLink)
			count := 0
			for err != nil && count < 3 && lctx.Err() == nil {
				logger.Warnf("Fail to list: %s, retry again", err.Error())
				// slow down
				time.Sleep(time.Millisecond * 100)

				objs, hasMore, nextToken2, err = store.List(lctx, prefix, marker, nextToken, "", maxResults, followLink)
				count++
			}
			logger.Debugf("Found %d object from %s in %s", len(objs), store, time.Since(startTime))
			if err != nil {
				if lctx.Err() != nil {
					return
				}
				// Telling that the listing has failed
				select {
				case out <- nil:
				case <-lctx.Done():
					return
				}
				logger.Errorf("Fail to list after %s: %s", marker, err.Error())
				break
			}
			nextToken = nextToken2
			if len(objs) > 0 && objs[0].Key() == marker {
				// workaround from a object store that is not compatible to S3.
				objs = objs[1:]
			}
		}
	}()
	return out, nil
}

// ListAll on all the keys that starts at marker from object storage.
func ListAll(store object.ObjectStorage, prefix, start, end string, followLink bool) (<-chan object.Object, error) {
	return listAll(ctx, store, prefix, start, end, followLink, true)
}

var bufPool = sync.Pool{
	New: func() interface{} {
		buf := make([]byte, bufferSize)
		return &buf
	},
}

func shouldRetry(err error) bool {
	if err == nil || errors.Is(err, utils.ErrSkipped) || errors.Is(err, utils.ErrExtlink) {
		return false
	}

	var eno syscall.Errno
	if errors.As(err, &eno) {
		switch eno {
		case syscall.EAGAIN, syscall.EINTR, syscall.EBUSY, syscall.ETIMEDOUT, syscall.EIO:
			return true
		default:
			return false
		}
	}
	return true
}

func try(n int, f func() error) (err error) {
	for i := 0; i < n; i++ {
		err = f()
		if !shouldRetry(err) {
			return
		}
		logger.Debugf("Try %d failed: %s", i+1, err)
		time.Sleep(time.Second * time.Duration(i*i))
	}
	return
}

func deleteObj(storage object.ObjectStorage, key string, dry bool) error {
	if dry {
		logger.Debugf("Will delete %s from %s", key, storage)
		deleted.Increment()
		return nil
	}
	start := time.Now()
	if err := try(3, func() error { return storage.Delete(ctx, key) }); err == nil {
		deleted.Increment()
		logger.Debugf("Deleted %s from %s in %s", key, storage, time.Since(start))
		return nil
	} else {
		failed.Increment()
		logger.Errorf("Failed to delete %s from %s in %s: %s", key, storage, time.Since(start), err)
		return err
	}
}

func calPartChksum(objStor object.ObjectStorage, key string, abort chan struct{}, offset, length int64) (uint32, error) {
	if l := currentLimiter(); l != nil {
		l.Wait(length)
	}
	select {
	case <-abort:
		return 0, fmt.Errorf("aborted")
	case concurrent <- 1:
		defer func() {
			<-concurrent
		}()
	}
	in, err := objStor.Get(ctx, key, offset, length)
	if err != nil {
		return 0, fmt.Errorf("dest get: %s", err)
	}
	defer in.Close()

	buf := bufPool.Get().(*[]byte)
	defer bufPool.Put(buf)
	var chksum uint32
	for left := int(length); left > 0; left -= bufferSize {
		bs := bufferSize
		if left < bufferSize {
			bs = left
		}
		*buf = (*buf)[:bs]
		if _, err = io.ReadFull(in, *buf); err != nil {
			return 0, fmt.Errorf("dest read: %s", err)
		}
		chksum = crc32.Update(chksum, crcTable, *buf)
	}
	return chksum, nil
}

func calObjChksum(objStor object.ObjectStorage, key string, abort chan struct{}, obj object.Object) (uint32, error) {
	var err error
	var chksum uint32
	if obj.Size() < maxBlock {
		return calPartChksum(objStor, key, abort, 0, obj.Size())
	}
	n := int((obj.Size()-1)/defaultPartSize) + 1
	errs := make(chan error, n)
	chksums := make([]chksumWithSz, n)
	for i := 0; i < n; i++ {
		go func(num int) {
			sz := int64(defaultPartSize)
			if num == n-1 {
				sz = obj.Size() - int64(num)*defaultPartSize
			}
			chksum, err := calPartChksum(objStor, key, abort, int64(num)*defaultPartSize, sz)
			chksums[num] = chksumWithSz{chksum, sz}
			errs <- err
		}(i)
	}
	for i := 0; i < n; i++ {
		if err = <-errs; err != nil {
			close(abort)
			break
		}
	}
	if err != nil {
		return 0, err
	}
	chksum = chksums[0].chksum
	for i := 1; i < n; i++ {
		chksum = crc32combine.CRC32Combine(crc32.Castagnoli, chksum, chksums[i].chksum, chksums[i].size)
	}
	return chksum, nil
}

func compObjPartBinary(src, dst object.ObjectStorage, key string, abort chan struct{}, offset, length int64) error {
	if length < 0 {
		return fmt.Errorf("invalid negative checksum length %d for %s", length, key)
	}
	if l := currentLimiter(); l != nil {
		l.Wait(length)
	}
	select {
	case <-abort:
		return fmt.Errorf("aborted")
	case concurrent <- 1:
		defer func() {
			<-concurrent
		}()
	}
	in, err := src.Get(ctx, key, offset, length)
	if err != nil {
		return fmt.Errorf("src get: %s", err)
	}
	defer in.Close()
	in2, err := dst.Get(ctx, key, offset, length)
	if err != nil {
		return fmt.Errorf("dest get: %s", err)
	}
	defer in2.Close()

	buf := bufPool.Get().(*[]byte)
	defer bufPool.Put(buf)
	buf2 := bufPool.Get().(*[]byte)
	defer bufPool.Put(buf2)
	for left := int(length); left > 0; left -= bufferSize {
		bs := bufferSize
		if left < bufferSize {
			bs = left
		}
		*buf = (*buf)[:bs]
		*buf2 = (*buf2)[:bs]
		if _, err = io.ReadFull(in, *buf); err != nil {
			return fmt.Errorf("src read: %s", err)
		}
		if _, err = io.ReadFull(in2, *buf2); err != nil {
			return fmt.Errorf("dest read: %s", err)
		}
		if !bytes.Equal(*buf, *buf2) {
			return fmt.Errorf("bytes not equal")
		}
	}
	return nil
}

func compObjBinary(src, dst object.ObjectStorage, key string, abort chan struct{}, obj object.Object) (bool, error) {
	if obj.Size() < 0 {
		// 正常情况下 marker 已被 withoutSize 去掉；走到这里说明对象大小已损坏
		// （例如旧版本 checkpoint 把 -4 直接反序列化成普通 size）。绝不能把
		// 负长度循环成 0 字节比较后返回 equal，否则 --check-all 会静默漏检。
		return false, fmt.Errorf("invalid negative object size %d for checksum: %s", obj.Size(), key)
	}
	var err error
	if obj.Size() < maxBlock {
		err = compObjPartBinary(src, dst, key, abort, 0, obj.Size())
	} else {
		n := int((obj.Size()-1)/defaultPartSize) + 1
		errs := make(chan error, n)
		for i := 0; i < n; i++ {
			go func(num int) {
				sz := int64(defaultPartSize)
				if num == n-1 {
					sz = obj.Size() - int64(num)*defaultPartSize
				}
				errs <- compObjPartBinary(src, dst, key, abort, int64(num)*defaultPartSize, sz)
			}(i)
		}
		for i := 0; i < n; i++ {
			if err = <-errs; err != nil {
				close(abort)
				break
			}
		}
	}
	equal := false
	if err != nil && err.Error() == "bytes not equal" {
		err = nil
	} else {
		equal = err == nil
	}
	return equal, err
}

func doCheckSum(src, dst object.ObjectStorage, key string, srcChksumPtr *uint32, obj object.Object, config *Config, equal *bool) error {
	if obj.IsSymlink() && config.Links && (config.CheckAll || config.CheckNew) {
		var srcLink, dstLink string
		var err error
		if s, ok := src.(object.SupportSymlink); ok {
			if srcLink, err = s.Readlink(key); err != nil {
				return err
			}
		}
		if s, ok := dst.(object.SupportSymlink); ok {
			if dstLink, err = s.Readlink(key); err != nil {
				return err
			}
		}
		*equal = srcLink == dstLink && srcLink != "" && dstLink != ""
		return nil
	}
	abort := make(chan struct{})
	var err error
	if srcChksumPtr != nil {
		var srcChksum uint32
		var dstChksum uint32
		srcChksum = *srcChksumPtr
		dstChksum, err = calObjChksum(dst, key, abort, obj)
		if err == nil {
			*equal = srcChksum == dstChksum
		} else {
			*equal = false
		}
	} else {
		*equal, err = compObjBinary(src, dst, key, abort, obj)
	}
	return err
}

// countChecked reports a successful verification once per object for counters;
// a post-copy verification can still run without inflating checked/checkedBytes.
func checkSum(src, dst object.ObjectStorage, key string, srcChksum *uint32, obj object.Object, config *Config, countChecked bool) (bool, error) {
	start := time.Now()
	var equal bool
	err := try(3, func() error { return doCheckSum(src, dst, key, srcChksum, obj, config, &equal) })
	if err == nil {
		if countChecked {
			checked.Increment()
			checkedBytes.IncrInt64(obj.Size())
		}
		if equal {
			logger.Debugf("Checked %s OK (and equal) in %s,", key, time.Since(start))
		} else {
			logger.Warnf("Checked %s OK (but NOT equal) in %s,", key, time.Since(start))
		}
	} else {
		logger.Errorf("Failed to check %s in %s: %s", key, time.Since(start), err)
	}
	return equal, err
}

var fastStreamRead = map[string]struct{}{"file": {}, "hdfs": {}, "jfs": {}, "gluster": {}}
var streamWrite = map[string]struct{}{"file": {}, "hdfs": {}, "sftp": {}, "gs": {}, "wasb": {}, "ceph": {}, "swift": {}, "webdav": {}, "jfs": {}, "gluster": {}}
var readInMem = map[string]struct{}{"mem": {}, "etcd": {}, "redis": {}, "tikv": {}, "mysql": {}, "postgres": {}, "sqlite3": {}}

func inMap(obj object.ObjectStorage, m map[string]struct{}) bool {
	_, ok := m[strings.Split(obj.String(), "://")[0]]
	return ok
}

func doCopySingle(src, dst object.ObjectStorage, key string, size int64, calChksum bool) (uint32, error) {
	if size > maxBlock && !inMap(dst, readInMem) && !inMap(src, fastStreamRead) {
		var err error
		var in io.Reader
		downer := newParallelDownloader(src, key, size, downloadBufSize, concurrent)
		defer downer.Close()
		if inMap(dst, streamWrite) {
			in = downer
		} else {
			var f *os.File
			// download the object into disk
			if f, err = os.CreateTemp("", "rep"); err != nil {
				logger.Warnf("create temp file: %s", err)
				return doCopySingle0(src, dst, key, size, calChksum)
			}
			_ = os.Remove(f.Name()) // will be deleted after Close()
			defer f.Close()
			buf := bufPool.Get().(*[]byte)
			defer bufPool.Put(buf)
			// hide f.ReadFrom to avoid discarding buf
			if _, err = io.CopyBuffer(struct{ io.Writer }{f}, downer, *buf); err == nil {
				_, err = f.Seek(0, 0)
				in = f
			}
		}
		r := &chksumReader{in, 0, calChksum}
		if err == nil {
			srcMeta, metaErr := getAndCacheSrcMeta(src, key)
			if metaErr != nil {
				return 0, metaErr
			}
			if mp, ok2 := dst.(object.MetadataPutter); ok2 {
				err = mp.PutWithMeta(ctx, key, &withProgress{r}, srcMeta)
				return r.chksum, err
			}
			err = dst.Put(ctx, key, &withProgress{r})
		}
		return r.chksum, err
	}
	return doCopySingle0(src, dst, key, size, calChksum)
}

// getAndCacheSrcMeta retrieves metadata from source and applies preserveMeta settings.
func getAndCacheSrcMeta(src object.ObjectStorage, key string) (object.ObjectMeta, error) {
	srcMeta, err := getSrcMeta(src, key)
	if err != nil {
		return object.ObjectMeta{}, err
	}
	if !preserveMeta {
		srcMeta.Metadata = nil
	}
	return srcMeta, nil
}

func doCopySingle0(src, dst object.ObjectStorage, key string, size int64, calChksum bool) (uint32, error) {
	concurrent <- 1
	defer func() {
		<-concurrent
	}()
	var in io.ReadCloser
	var err error
	// 先判"目标端不支持空 key"并提前返回：Head("") 的失败不能被当成复制失败。
	if size == 0 && key == "" && !object.IsFileSystem(dst) {
		ps := strings.SplitN(dst.String(), "/", 4)
		if len(ps) == 4 && ps[3] == "" {
			logger.Warnf("empty key is not support by %s, ignore it", dst)
			return 0, nil
		}
	}
	srcMeta, err := getAndCacheSrcMeta(src, key)
	if err != nil {
		return 0, err
	}
	if size == 0 {
		if object.IsFileSystem(src) {
			// for check permissions
			r, err := src.Get(ctx, key, 0, -1)
			if err != nil {
				return 0, err
			}
			_ = r.Close()
		}
		in = io.NopCloser(bytes.NewReader(nil))
	} else {
		in, err = src.Get(ctx, key, 0, size)
		if err != nil {
			if _, e := src.Head(ctx, key); os.IsNotExist(e) {
				logger.Debugf("Head src %s: %s", key, err)
				err = utils.ErrSkipped
			}
			return 0, err
		}
	}
	r := &chksumReader{in, 0, calChksum}
	defer in.Close()
	if mp, ok := dst.(object.MetadataPutter); ok {
		err = mp.PutWithMeta(ctx, key, &withProgress{r}, srcMeta)
		return r.chksum, err
	}
	err = dst.Put(ctx, key, &withProgress{r})
	return r.chksum, err
}

// getSrcMeta retrieves metadata (content-type and user-defined headers) from source object.
//
// Head 走 headWithRetry（3 次重试），并且**不再吞错**：一次瞬时 429/超时如果被当成
// "源端没有元数据"，空 ObjectMeta 会被写进目标端——Content-Type 变成 SDK 猜的值、
// user metadata 直接丢失——而对象仍会被记成 copied、gate 仍会 RecordSuccess，
// 事后从 DB 完全查不出来。
//
// 源对象在 listing 之后被删除时返回 utils.ErrSkipped，与 doCopySingle0 原有的
// "Get 失败 + Head 确认不存在 → skipped" 语义保持一致。
func getSrcMeta(src object.ObjectStorage, key string) (object.ObjectMeta, error) {
	srcObj, notExists, err := headWithRetry(src, key)
	if err != nil {
		return object.ObjectMeta{}, fmt.Errorf("head source %s: %w", key, err)
	}
	if notExists {
		return object.ObjectMeta{}, utils.ErrSkipped
	}
	return srcMetaOf(srcObj), nil
}

// transformMetadata renames the ecs_meta_version key to ecs-meta-version and
// appends last-modify-time formatted from the source object's mtime.
func transformMetadata(meta map[string]string, mtime time.Time) map[string]string {
	if meta == nil {
		meta = make(map[string]string, 1)
	}
	for k, v := range meta {
		// S3 and other backends may return canonicalized headers (e.g. Ecs_meta_version), so match case-insensitively
		if strings.EqualFold(k, "ecs_meta_version") {
			delete(meta, k)
			meta["ecs-meta-version"] = v
		}
	}
	// S3 等后端返回的 LastModified 是 UTC，先转换为本地时区再格式化
	meta["last-modify-time"] = mtime.Local().Format("2006-01-02 15:04:05")
	return meta
}

// parseDbRecordStatus 将 CLI 传入的状态字符串解析为 ObjectStatus 集合。
// 普通同步的默认值 copied,failed 来自 CLI flag 的 Value（cmd/sync.go），
// 而非本函数；本函数仅在传入空切片时返回 nil（不过滤）。
// isScan 为 true 时允许 scan 特有状态（missing/differs/matches/extra）。
// 注意：该过滤只作用于正常同步路径的 recordSyncObject；
// scanOnly/scanSingle 直接调用 RecordObject，不经过此过滤。
func parseDbRecordStatus(vals []string, isScan bool) (map[sync_db.ObjectStatus]struct{}, error) {
	// 未显式配置时保持旧行为：不过滤任何状态。
	if len(vals) == 0 {
		return nil, nil
	}
	allowed := map[string]sync_db.ObjectStatus{
		"copied":  sync_db.StatusCopied,
		"skipped": sync_db.StatusSkipped,
		"failed":  sync_db.StatusFailed,
		"deleted": sync_db.StatusDeleted,
	}
	if isScan {
		allowed["missing"] = sync_db.StatusMissing
		allowed["differs"] = sync_db.StatusDiffers
		allowed["matches"] = sync_db.StatusMatches
		allowed["extra"] = sync_db.StatusExtra
	}

	seen := make(map[sync_db.ObjectStatus]struct{})
	for _, v := range vals {
		v = strings.ToLower(strings.TrimSpace(v))
		if v == "" {
			continue
		}
		s, ok := allowed[v]
		if !ok {
			return nil, fmt.Errorf("invalid --db-record-status value: %q (allowed: %s)", v, strings.Join(func() []string {
				keys := make([]string, 0, len(allowed))
				for k := range allowed {
					keys = append(keys, k)
				}
				sort.Strings(keys)
				return keys
			}(), ", "))
		}
		seen[s] = struct{}{}
	}
	return seen, nil
}

// recordSyncObject sends an object sync result to the db service (non-blocking).
// 受 dbRecordStatusSet 控制，不在白名单内的状态不会被写入 DB 明细表。
func recordSyncObject(jobID, key string, size int64, startTime time.Time, status sync_db.ObjectStatus, errMsg string) {
	if syncDbService == nil {
		return
	}
	if dbRecordStatusSet != nil {
		if _, ok := dbRecordStatusSet[status]; !ok {
			return
		}
	}
	_ = syncDbService.RecordObject(sync_db.ObjectRecord{
		JobID:     jobID,
		SourceKey: key,
		TargetKey: key,
		Size:      size,
		Status:    status,
		ErrorMsg:  errMsg,
		StartTime: startTime,
		EndTime:   time.Now(),
	})
}

// recordDeleteResult 记录删除任务结果：失败记 failed（带错误信息），成功记 deleted。
// size 必须由调用方用 withoutSize(obj).Size() 还原（obj.Size() 是负数任务标记）。
func recordDeleteResult(key string, size int64, err error) {
	if syncDbService == nil {
		return
	}
	if err != nil {
		recordSyncObject(syncDbJobID, key, size, time.Now(), sync_db.StatusFailed, err.Error())
	} else {
		recordSyncObject(syncDbJobID, key, size, time.Now(), sync_db.StatusDeleted, "")
	}
}

type withProgress struct {
	r io.Reader
}

func (w *withProgress) Read(b []byte) (int, error) {
	if l := currentLimiter(); l != nil {
		l.Wait(int64(len(b)))
	}
	n, err := w.r.Read(b)
	copiedBytes.IncrInt64(int64(n))
	return n, err
}

func dynAlloc(size int) []byte {
	zeros := utils.PowerOf2(size)
	b := *dynPools[zeros].Get().(*[]byte)
	if cap(b) < size {
		panic(fmt.Sprintf("%d < %d", cap(b), size))
	}
	return b[:size]
}

func dynFree(b []byte) {
	dynPools[utils.PowerOf2(cap(b))].Put(&b)
}

var dynPools []*sync.Pool

func init() {
	dynPools = make([]*sync.Pool, 33) // 1 - 8G
	for i := 0; i < 33; i++ {
		func(bits int) {
			dynPools[i] = &sync.Pool{
				New: func() interface{} {
					b := make([]byte, 1<<bits)
					return &b
				},
			}
		}(i)
	}
}

func doUploadPart(src, dst object.ObjectStorage, srckey string, off, size int64, key, uploadID string, num int, calChksum bool) (*object.Part, uint32, error) {
	if l := currentLimiter(); l != nil {
		l.Wait(size)
	}
	start := time.Now()
	sz := size
	data := dynAlloc(int(size))
	defer dynFree(data)
	var part *object.Part
	var chksum uint32
	err := try(3, func() error {
		in, err := src.Get(ctx, srckey, off, sz)
		if err != nil {
			return err
		}
		defer in.Close()
		r := &chksumReader{in, 0, calChksum}
		if _, err = io.ReadFull(r, data); err != nil {
			return err
		}
		chksum = r.chksum
		// PartNumber starts from 1
		part, err = dst.UploadPart(ctx, key, uploadID, num+1, data)
		return err
	})
	if err != nil {
		logger.Warnf("Failed to copy data of %s part %d: %s", key, num, err)
		return nil, 0, fmt.Errorf("part %d: %s", num, err)
	}
	logger.Debugf("Copied data of %s part %d in %s", key, num, time.Since(start))
	return part, chksum, nil
}

func choosePartSize(upload *object.MultipartUpload, size int64) int64 {
	partSize := int64(upload.MinPartSize)
	if partSize == 0 {
		partSize = defaultPartSize
	}
	if size > partSize*int64(upload.MaxCount) {
		partSize = size / int64(upload.MaxCount)
		partSize = ((partSize-1)>>20 + 1) << 20 // align to MB
	}
	return partSize
}

func doCopyRange(src, dst object.ObjectStorage, key string, off, size int64, upload *object.MultipartUpload, num int, abort chan struct{}, calChksum bool) (*object.Part, uint32, error) {
	select {
	case <-abort:
		return nil, 0, fmt.Errorf("aborted")
	case concurrent <- 1:
		defer func() {
			<-concurrent
		}()
	}

	limits := dst.Limits()
	if size <= 32<<20 || !limits.IsSupportUploadPartCopy {
		return doUploadPart(src, dst, key, off, size, key, upload.UploadID, num, calChksum)
	}

	tmpkey := fmt.Sprintf("%s.part%d", key, num)
	var up *object.MultipartUpload
	var err error
	err = try(3, func() error {
		up, err = dst.CreateMultipartUpload(ctx, tmpkey)
		return err
	})
	if err != nil {
		return nil, 0, fmt.Errorf("range(%d,%d): %s", off, size, err)
	}

	partSize := choosePartSize(up, size)
	n := int((size-1)/partSize) + 1
	logger.Debugf("Copying data of %s (range: %d,%d) as %d parts (size: %d): %s", key, off, size, n, partSize, up.UploadID)
	parts := make([]*object.Part, n)
	chksums := make([]uint32, n)
	var tmpChksum uint32

	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		sz := partSize
		if i == n-1 {
			sz = size - int64(i)*partSize
		}
		go func(num int, sz int64) {
			select {
			case <-abort:
				errs <- fmt.Errorf("aborted")
				return
			default:
			}
			var chksum uint32
			var perr error
			parts[num], chksum, perr = doUploadPart(src, dst, key, off+int64(num)*partSize, sz, tmpkey, up.UploadID, num, calChksum)
			if perr != nil {
				errs <- fmt.Errorf("range(%d,%d): %s", off, size, perr)
				return
			}
			if calChksum {
				// doUploadPart already computed the part checksum when the data
				// was streamed locally (non-copy path). For server-side copy it
				// returns 0, in which case we re-read the uploaded part below.
				chksums[num] = chksum
				errs <- nil
				return
			}
			errs <- nil
		}(i, sz)
	}

	for i := 0; i < n; i++ {
		if err = <-errs; err != nil {
			dst.AbortUpload(ctx, tmpkey, up.UploadID)
			return nil, 0, err
		}
	}

	if calChksum {
		// Combine per-part checksums. Reuse the checksum computed during the
		// upload when available; only re-read the uploaded part from the target
		// when it wasn't computed (server-side copy path), avoiding a full
		// second read of parts whose checksum we already have.
		for i := 0; i < n; i++ {
			sz := partSize
			if i == n-1 {
				sz = size - int64(i)*partSize
			}
			var chksum uint32
			if chksums[i] != 0 {
				chksum = chksums[i]
			} else {
				var cerr error
				chksum, cerr = calPartChksum(dst, tmpkey, abort, int64(i)*partSize, sz)
				if cerr != nil {
					dst.AbortUpload(ctx, tmpkey, up.UploadID)
					return nil, 0, fmt.Errorf("range(%d,%d) checksum: %s", off, size, cerr)
				}
			}
			if i == 0 {
				tmpChksum = chksum
			} else {
				tmpChksum = crc32combine.CRC32Combine(crc32.Castagnoli, tmpChksum, chksum, sz)
			}
		}
	}

	err = try(3, func() error { return dst.CompleteUpload(ctx, tmpkey, up.UploadID, parts) })
	if err != nil {
		dst.AbortUpload(ctx, tmpkey, up.UploadID)
		return nil, 0, fmt.Errorf("multipart: %s", err)
	}
	var part *object.Part
	err = try(3, func() error {
		part, err = dst.UploadPartCopy(ctx, key, upload.UploadID, num+1, tmpkey, 0, size)
		return err
	})
	_ = dst.Delete(ctx, tmpkey)
	return part, tmpChksum, err
}

func doCopyMultiple(src, dst object.ObjectStorage, key string, size int64, mtime time.Time, upload *object.MultipartUpload, calChksum bool, uploads multipartUploads) (uint32, error) {
	limits := dst.Limits()
	if size > limits.MaxPartSize*int64(upload.MaxCount) {
		return 0, fmt.Errorf("object size %d is too large to copy", size)
	}
	partSize := choosePartSize(upload, size)
	n := int((size-1)/partSize) + 1
	logger.Debugf("Copying data of %s as %d parts (size: %d): %s", key, n, partSize, upload.UploadID)
	abort := make(chan struct{})
	parts := make([]*object.Part, n)
	errs := make(chan error, n)
	chksums := make([]chksumWithSz, n)
	var err error

	var state *multipartUploadState
	if uploads != nil {
		state = uploads.EnsureMultipartUploadState(key, size, mtime, partSize, upload)
	}

	for i := 0; i < n; i++ {
		sz := partSize
		if i == n-1 {
			sz = size - int64(i)*partSize
		}
		if state != nil {
			if p, chksum, ok := uploads.GetMultipartPart(state, i+1, calChksum); ok {
				parts[i] = p
				errs <- nil
				if calChksum {
					chksums[i] = chksumWithSz{chksum, sz}
				}
				continue
			}
		}
		go func(num int) {
			var copyErr error
			var chksum uint32
			parts[num], chksum, copyErr = doCopyRange(src, dst, key, int64(num)*partSize, sz, upload, num, abort, calChksum)
			chksums[num] = chksumWithSz{chksum, sz}
			if copyErr == nil {
				copiedBytes.IncrInt64(sz)
				if state != nil {
					uploads.MarkMultipartPart(key, state, parts[num], chksum, calChksum)
				}
			}
			errs <- copyErr
		}(i)
	}

	for i := 0; i < n; i++ {
		if err = <-errs; err != nil {
			close(abort)
			break
		}
	}
	if err == nil {
		err = try(3, func() error { return dst.CompleteUpload(ctx, key, upload.UploadID, parts) })
	}
	if err != nil {
		if uploads == nil {
			dst.AbortUpload(ctx, key, upload.UploadID)
		} else if _, e := src.Head(ctx, key); os.IsNotExist(e) {
			dst.AbortUpload(ctx, key, upload.UploadID)
			uploads.FinishMultipartUpload(key)
		}
		return 0, fmt.Errorf("multipart: %s", err)
	}
	if uploads != nil {
		uploads.FinishMultipartUpload(key)
	}
	var chksum uint32
	if calChksum {
		chksum = chksums[0].chksum
		for i := 1; i < n; i++ {
			chksum = crc32combine.CRC32Combine(crc32.Castagnoli, chksum, chksums[i].chksum, chksums[i].size)
		}
	}

	return chksum, nil
}

func InitForCopyData() {
	concurrent = make(chan int, 10)
	progress := utils.NewProgress(true)
	copied = progress.AddCountSpinner("Copied objects")
	copiedBytes = progress.AddByteSpinner("Copied bytes")
}

// initBandwidthLimiter creates the mixed bandwidth limiter (local --bwlimit and
// optional global traffic-control) and starts the traffic-control polling
// goroutine. Returns the channel that stops the poller; the caller must close
// it when done (the normal pipeline closes it in syncExitFunc).
func initBandwidthLimiter(config *Config) chan struct{} {
	var localLimit *ratelimit.Bucket
	if config.BWLimit > 0 {
		bps := float64(config.BWLimit*1e6/8) * 0.85 // 15% overhead
		localLimit = ratelimit.NewBucketWithRate(bps, int64(bps)/10)
	}
	var gLimit *globalLimit
	var checkBalanceDone chan struct{}
	if config.TrafficControlURL != "" {
		gLimit = &globalLimit{address: config.TrafficControlURL}
		checkBalanceDone = make(chan struct{})
		go func() {
			ticker := time.NewTicker(time.Millisecond * 10)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					gLimit.checkBalance()
				case <-checkBalanceDone:
					return
				}
			}
		}()
	}
	if localLimit != nil || gLimit != nil {
		limiter.Store(&mixedLimiter{
			global: gLimit,
			local:  localLimit,
		})
	} else {
		limiter.Store(nil)
	}
	return checkBalanceDone
}

func CopyData(src, dst object.ObjectStorage, key string, size int64, calChksum bool) (uint32, error) {
	return copyData(src, dst, key, size, time.Time{}, calChksum, nil)
}

func copyData(src, dst object.ObjectStorage, key string, size int64, mtime time.Time, calChksum bool, uploads multipartUploads) (uint32, error) {
	start := time.Now()
	var err error
	var srcChksum uint32
	if size <= multipartCheckpointThreshold {
		uploads = nil
	}
	if size < maxBlock {
		err = try(3, func() (err error) {
			srcChksum, err = doCopySingle(src, dst, key, size, calChksum)
			return
		})
	} else {
		var upload *object.MultipartUpload
		if uploads != nil {
			upload = uploads.FindMultipartUpload(key, size, mtime)
		}
		if upload != nil {
			srcChksum, err = doCopyMultiple(src, dst, key, size, mtime, upload, calChksum, uploads)
			if err != nil {
				dst.AbortUpload(ctx, key, upload.UploadID)
				uploads.FinishMultipartUpload(key)
				upload = nil
			}
		}
		if upload == nil {
			// Try metadata-aware multipart upload (always for ContentType)
			srcMeta, metaErr := getSrcMeta(src, key)
			if metaErr != nil {
				return 0, metaErr
			}
			if !preserveMeta {
				srcMeta.Metadata = nil
			}
			if srcMeta.ContentType != "" || len(srcMeta.Metadata) > 0 {
				if mc, ok2 := dst.(object.MetadataMultipartCreator); ok2 {
					upload, err = mc.CreateMultipartUploadWithMeta(ctx, key, srcMeta)
				}
			}
			if upload == nil {
				upload, err = dst.CreateMultipartUpload(ctx, key)
			}
			if err == nil {
				srcChksum, err = doCopyMultiple(src, dst, key, size, mtime, upload, calChksum, uploads)
			} else if err == utils.ErrNotSUP {
				err = try(3, func() (err error) {
					srcChksum, err = doCopySingle(src, dst, key, size, calChksum)
					return
				})
			} else { // other error retry
				if err = try(2, func() error {
					upload, err = dst.CreateMultipartUpload(ctx, key)
					return err
				}); err == nil {
					srcChksum, err = doCopyMultiple(src, dst, key, size, mtime, upload, calChksum, uploads)
				}
			}
		}
	}

	if err == nil {
		logger.Debugf("Copied data of %s (%d bytes) in %s", key, size, time.Since(start))
	} else {
		if _, e := src.Head(ctx, key); os.IsNotExist(e) {
			logger.Debugf("Head src %s: %s", key, err)
			err = utils.ErrSkipped
			return 0, err
		}
		logger.Errorf("Failed to copy data of %s in %s: %s", key, time.Since(start), err)
	}
	return srcChksum, err
}

type holder struct {
	done chan struct{}
}

var muHolder sync.Mutex
var holders []*holder

func fetchTask(tasks chan object.Object) (t object.Object, done func()) {
	muHolder.Lock()
	if len(holders) > 0 {
		h := holders[len(holders)-1]
		holders = holders[:len(holders)-1]
		muHolder.Unlock()
		<-h.done
		muHolder.Lock()
	}
	// Release lock before blocking channel read
	muHolder.Unlock()
	if t = <-tasks; t == nil {
		return nil, func() {}
	}
	size := t.Size()
	if size == markChecksum {
		size = withoutSize(t).Size()
	}
	if size >= maxBlock*2 {
		done := make(chan struct{})
		h := &holder{done: done}
		n := min(int(size)/maxBlock, 20)
		muHolder.Lock()
		for i := 1; i < n; i++ {
			holders = append(holders, h)
		}
		muHolder.Unlock()
		return t, func() { close(done) }
	} else {
		return t, func() {}
	}
}

func worker(tasks chan object.Object, src, dst object.ObjectStorage, config *Config, checkpointMgr *CheckpointManager, uploads multipartUploads) {
	for {
		obj, done := fetchTask(tasks)
		if obj == nil {
			break
		}
		key := obj.Key()
		var taskErr error

		switch obj.Size() {
		case markDeleteDst:
			taskErr = deleteObj(dst, key, config.Dry)
			recordDeleteResult(key, withoutSize(obj).Size(), taskErr)
		case markChecksum:
			if config.Dry {
				logger.Debugf("Will compare checksum for %s", key)
				checked.Increment()
				if syncDbService != nil {
					recordSyncObject(syncDbJobID, key, withoutSize(obj).Size(), time.Now(), sync_db.StatusSkipped, "")
				}
				break
			}
			obj = withoutSize(obj)
			// markChecksum is a verify-then-copy optimization that only makes
			// sense when a checksum mode is requested. The checked/checkedBytes
			// counters are initialized only for CheckAll/CheckNew/CheckChange,
			// so calling checkSum without one of those would nil-deref.
			if config.CheckAll || config.CheckNew || config.CheckChange {
				if equal, err := checkSum(src, dst, key, nil, obj, config, true); err != nil {
					failed.Increment()
					taskErr = err
					if syncDbService != nil {
						recordSyncObject(syncDbJobID, key, obj.Size(), time.Now(), sync_db.StatusFailed, err.Error())
					}
					break
				} else if equal {
					skipped.Increment()
					skippedBytes.IncrInt64(obj.Size())
					if syncDbService != nil {
						recordSyncObject(syncDbJobID, key, obj.Size(), time.Now(), sync_db.StatusSkipped, "")
					}
					break
				}
			}
			// checkSum not equal (or verification disabled), copy the object
			fallthrough
		default:
			if config.Dry {
				logger.Debugf("Will copy %s (%d bytes)", obj.Key(), obj.Size())
				copied.Increment()
				copiedBytes.IncrInt64(obj.Size())
				break
			}
			var err error
			var srcChksum uint32

			if config.Links && obj.IsSymlink() {
				if err = copyLink(src, dst, key); err != nil {
					logger.Errorf("copy link failed: %s", err)
				}
			} else {
				srcChksum, err = copyData(src, dst, key, obj.Size(), obj.Mtime(), config.CheckAll || config.CheckNew, uploads)
			}
			if errors.Is(err, utils.ErrExtlink) {
				logger.Warnf("Skip external link %s: %s", key, err)
				err = utils.ErrSkipped
			}

			if err == nil && config.CheckChange {
				err = checkChange(src, dst, obj, key, config)
			}

			if err == nil && (config.CheckAll || config.CheckNew) {
				var equal bool
				// --check-all already counted this object during its pre-copy check.
				// --check-new did not, so only --check-new counts the post-copy check.
				if equal, err = checkSum(src, dst, key, &srcChksum, obj, config, !config.CheckAll); err == nil && !equal {
					err = fmt.Errorf("checksums of copied object %s don't match", key)
				}
			}
			if err == nil {
				if mc, ok := dst.(object.MtimeChanger); ok {
					if err = mc.Chtimes(obj.Key(), obj.Mtime()); err != nil && !errors.Is(err, utils.ErrNotSUP) {
						logger.Warnf("Update mtime of %s: %s", key, err)
					}
				}
				// --delete-src-after 的源端删除必须先于“成功”审计与 gate 记录：
				// 删除失败时对象整体按 failed 处理（明细写 failed、gate 不写 success、
				// checkpoint 保留为 failed），否则 job 报 failed 而明细/gate 却写
				// copied/success，下一轮第一层门卫还会 GateSkip 掉它，失败彻底消失。
				var delErr error
				if config.DeleteSrcAfter {
					if obj.IsDir() {
						srcDelayDelMu.Lock()
						srcDelayDel = append(srcDelayDel, key)
						srcDelayDelMu.Unlock()
					} else {
						delErr = deleteObj(src, key, false)
					}
				}
				if delErr != nil {
					// deleteObj 已经 failed.Increment() 并打了日志。
					taskErr = delErr
					if syncDbService != nil {
						recordSyncObject(syncDbJobID, key, obj.Size(), time.Now(), sync_db.StatusFailed, delErr.Error())
					}
					if gateBuf != nil {
						RecordFailure(gateBuf, obj, delErr, 0)
					}
				} else {
					copied.Increment()
					if syncDbService != nil {
						recordSyncObject(syncDbJobID, key, obj.Size(), time.Now(), sync_db.StatusCopied, "")
					}
					if gateBuf != nil {
						RecordSuccess(gateBuf, obj, 0)
					}
				}
			} else if errors.Is(err, utils.ErrSkipped) {
				skipped.Increment()
				if syncDbService != nil {
					recordSyncObject(syncDbJobID, key, obj.Size(), time.Now(), sync_db.StatusSkipped, "")
				}
			} else {
				failed.Increment()
				logger.Errorf("Failed to copy object %s: %s", key, err)
				taskErr = err
				if syncDbService != nil {
					recordSyncObject(syncDbJobID, key, obj.Size(), time.Now(), sync_db.StatusFailed, err.Error())
				}
				if gateBuf != nil {
					RecordFailure(gateBuf, obj, err, 0)
				}
			}
		}

		trackCheckpointCompletion(key, taskErr, checkpointMgr, config)
		untrackScannedKey(key)
		incrHandled(1)
		done()
	}
}

func checkChange(src, dst object.ObjectStorage, obj object.Object, key string, config *Config) error {
	if obj == nil || config.Links && obj.IsSymlink() {
		return nil // ignore symlink
	}
	if cur, err := src.Head(ctx, key); err == nil {
		if !config.CheckAll && !config.CheckNew {
			checked.Increment()
			checkedBytes.IncrInt64(obj.Size())
		}
		equal := cur.Size() == obj.Size()
		if equal && !cur.Mtime().Equal(obj.Mtime()) {
			// Head of an object may not return the millisecond part of mtime as List
			equal = cur.Mtime().Unix() == obj.Mtime().Unix() && cur.Mtime().UnixMilli()%1000 == 0
		}
		if !equal {
			return fmt.Errorf("%s changed during sync. Original: size=%d, mtime=%s; Current: size=%d, mtime=%s",
				cur.Key(), obj.Size(), obj.Mtime(), cur.Size(), cur.Mtime())
		}
		if dstObj, err := dst.Head(ctx, key); err == nil {
			if cur.Size() != dstObj.Size() {
				return fmt.Errorf("copied %s size mismatch: original=%d, current=%d", key, obj.Size(), dstObj.Size())
			}
			return nil
		} else {
			return fmt.Errorf("check %s in %s: %s", key, dst, err)
		}
	} else if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("object %s was removed during sync", key)
	} else {
		return fmt.Errorf("check %s in %s: %s", key, src, err)
	}
}

func copyLink(src object.ObjectStorage, dst object.ObjectStorage, key string) error {
	if p, err := src.(object.SupportSymlink).Readlink(key); err != nil {
		return err
	} else {
		if err := dst.Delete(ctx, key); err != nil {
			logger.Debugf("Deleted %s from %s ", key, dst)
			return err
		}
		// TODO: use relative path based on option
		return dst.(object.SupportSymlink).Symlink(p, key)
	}
}

type objWithSize struct {
	object.Object
	nsize int64
}

func (o *objWithSize) Size() int64 {
	return o.nsize
}

type fileWithSize struct {
	object.File
	nsize int64
}

func (o *fileWithSize) Size() int64 {
	return o.nsize
}

type objWithMultipart struct {
	object.Object
	checkpoint *multipartUploadState
}

type fileWithMultipart struct {
	object.File
	checkpoint *multipartUploadState
}

func withSize(o object.Object, nsize int64) object.Object {
	if f, ok := o.(object.File); ok {
		return &fileWithSize{f, nsize}
	}
	return &objWithSize{o, nsize}
}

func withMultipart(o object.Object, checkpoint *multipartUploadState) object.Object {
	if f, ok := o.(object.File); ok {
		return &fileWithMultipart{f, checkpoint}
	}
	return &objWithMultipart{o, checkpoint}
}

func multipartCheckpoint(o object.Object) *multipartUploadState {
	switch w := o.(type) {
	case *objWithMultipart:
		return w.checkpoint
	case *fileWithMultipart:
		return w.checkpoint
	}
	return nil
}

func withoutMultipart(o object.Object) object.Object {
	switch w := o.(type) {
	case *objWithMultipart:
		return w.Object
	case *fileWithMultipart:
		return w.File
	}
	return o
}

func withoutSize(o object.Object) object.Object {
	switch w := o.(type) {
	case *objWithSize:
		return w.Object
	case *fileWithSize:
		return w.File
	}
	return o
}

// checkpointSizeMarkerField 是 checkpoint 里专门保存 sync 内部 size 标记的字段：
// -4 = markChecksum（待 checksum 校验任务），-2 = markDeleteDst（待删除任务）。
// 这两个标记靠 objWithSize/fileWithSize 包装并把 Size() 改成负数实现，但 checkpoint
// 只能存 key/size/mtime 这类标量；不单独保存 marker 的话，恢复后会丢掉原对象 size，
// 甚至让 compObjBinary 把负长度当成 0 字节相等（--check-all 静默漏检）。
const checkpointSizeMarkerField = "size_marker"

// marshalCheckpointObject 在 object.MarshalObject 基础上保存 size 标记包装的
// 原始对象大小和 marker，供 checkpoint 续跑时还原。
func marshalCheckpointObject(obj object.Object) map[string]interface{} {
	m := object.MarshalObject(obj)
	var marker int64
	var base object.Object
	switch w := obj.(type) {
	case *objWithSize:
		marker = w.nsize
		base = w.Object
	case *fileWithSize:
		marker = w.nsize
		base = w.File
	default:
		return m
	}
	m["size"] = base.Size()
	m[checkpointSizeMarkerField] = marker
	return m
}

// unmarshalCheckpointObject 与 marshalCheckpointObject 配对。旧 checkpoint 若只留下
// 负 size、没有 size_marker 字段，会按普通对象恢复；后续 checkSum 的负长度保护会
// 报错而不是伪判 equal（不会静默漏检）。
func unmarshalCheckpointObject(m map[string]interface{}) object.Object {
	obj := object.UnmarshalObject(m)
	if obj == nil {
		return nil
	}
	if marker, ok := checkpointSizeMarker(m); ok {
		return withSize(obj, marker)
	}
	return obj
}

func checkpointSizeMarker(m map[string]interface{}) (int64, bool) {
	switch v := m[checkpointSizeMarkerField].(type) {
	case float64:
		return int64(v), true
	case int64:
		return v, true
	case int:
		return int64(v), true
	case json.Number:
		n, err := v.Int64()
		return n, err == nil
	default:
		return 0, false
	}
}

var dstDelayDelMu sync.Mutex
var dstDelayDel []string
var srcDelayDelMu sync.Mutex
var srcDelayDel []string

func handleExtraObject(tasks chan<- object.Object, dstobj object.Object, config *Config, checkpointMgr *CheckpointManager, prefix string) bool {
	if checkpointMgr.isCheckpointKey(dstobj.Key()) {
		return false
	}
	incrTotal(1)
	if !config.DeleteDst || !config.Dirs && dstobj.IsDir() {
		logger.Debug("Ignore extra object", dstobj.Key())
		extra.Increment()
		extraBytes.IncrInt64(dstobj.Size())
		return false
	}
	if atomic.LoadInt64(&config.Limit) == 0 {
		logger.Debug("Ignore extra object after reaching --limit", dstobj.Key())
		extra.Increment()
		extraBytes.IncrInt64(dstobj.Size())
		return false
	}
	// --limit 计的是本轮实际处理的对象（源对象 + 真正发生删除的 extra），
	// 必须和源对象使用同一个原子 claim 入口，否则：
	//   - 先为源对象扣到 0，再处理 extra 时又扣成 -1 → 负数被当作 unlimited；
	//   - 并发 producer 的 Load==0 检查与无条件 LimitDecr 之间是 check-then-act 竞态。
	// 如果额度已经耗尽，只把该 extra 记作 extra（不删除），并让当前 producer
	// 停止，避免继续扫描或丢掉已经占用的额度。
	if !claimLimit(config) {
		logger.Debug("Ignore extra object after reaching --limit", dstobj.Key())
		extra.Increment()
		extraBytes.IncrInt64(dstobj.Size())
		return true
	}
	if dstobj.IsDir() {
		dstDelayDelMu.Lock()
		dstDelayDel = append(dstDelayDel, dstobj.Key())
		dstDelayDelMu.Unlock()
	} else {
		obj := withSize(dstobj, markDeleteDst)
		if checkpointMgr != nil {
			checkpointMgr.AddPendingKey(prefix, obj)
		}
		tasks <- obj
	}
	return atomic.LoadInt64(&config.Limit) == 0
}

func startSingleProducer(tasks chan<- object.Object, src, dst object.ObjectStorage, prefix string, config *Config, checkpointMgr *CheckpointManager) error {
	start, end := config.Start, config.End
	logger.Debugf("maxResults: %d, defaultPartSize: %d, maxBlock: %d", maxResults, defaultPartSize, maxBlock)

	startAfter := start
	includeStart := true
	if lastKey := checkpointMgr.GetLastListedKey(prefix); lastKey != "" {
		startAfter = lastKey
		includeStart = false
	}

	listCtx, cancelList := context.WithCancel(ctx)
	defer cancelList()
	srckeys, err := listAll(listCtx, src, prefix, startAfter, end, !config.Links, includeStart)
	if err != nil {
		return fmt.Errorf("list %s: %s", src, err)
	}

	var dstkeys <-chan object.Object
	if config.ForceUpdate {
		t := make(chan object.Object)
		close(t)
		dstkeys = t
	} else {
		dstkeys, err = listAll(listCtx, dst, prefix, startAfter, end, !config.Links, includeStart)
		if err != nil {
			cancelList()
			for range srckeys {
			}
			return fmt.Errorf("list %s: %s", dst, err)
		}
	}
	err = produce(tasks, dst, srckeys, dstkeys, config, checkpointMgr, prefix)
	// produce 可能因 listing 失败、--limit 等提前返回；此时 filter 已因 done 关闭退出，
	// 但 listAll 的流式 goroutine 还可能阻塞在发送上。先取消本轮 listing context 让
	// List/ListAll 返回并关闭 channel，再排空残留值（取消后很快结束，不会读完整源端）。
	cancelList()
	for range srckeys {
	}
	for range dstkeys {
	}
	return err
}

func produce(tasks chan<- object.Object, dst object.ObjectStorage, srckeys, dstkeys <-chan object.Object, config *Config, checkpointMgr *CheckpointManager, prefix string, restoring ...bool) (retErr error) {
	restoreMode := len(restoring) > 0 && restoring[0]
	produceDone := make(chan struct{})
	defer close(produceDone)
	srckeys = filter(srckeys, config.rules, config, produceDone)
	dstkeys = filter(dstkeys, config.rules, config, produceDone)

	// --check-all 必须逐对象校验，不能被门卫跳过；即使调用方绕过 Sync 的
	// gate 初始化直接注入 gateSvc，这里也要退回无门卫的比较逻辑。
	gateActive := gateSvc != nil && !config.CheckAll

	// 第一层门卫是否启用：
	// - --force-update 时门卫无意义（强制覆盖）；
	// - --ignore-existing 的 skip 决策完全由 dst listing 决定，门卫的 DB 状态不影响决策，
	//   逐对象查询纯属浪费，直接跳过。
	useFirstGate := gateActive && !config.ForceUpdate && !config.IgnoreExisting
	var srcCh <-chan gatedObject
	if useFirstGate {
		// 批量预取 gate 记录，避免单 goroutine 逐对象 SELECT（N+1 查询）拖慢 produce
		srcCh = prefetchGateRecords(gateSvc, srckeys, produceDone)
	} else {
		srcCh = passThroughObjects(srckeys, produceDone)
	}

	var dstobj object.Object

	defer func() {
		if checkpointMgr != nil && retErr == nil && !restoreMode {
			checkpointMgr.MarkListDone(prefix)
		}
	}()

	// skipItAs 记录一次跳过。status 默认为 StatusSkipped；传入 StatusDstMissing 时
	// 走 recordModeObject 绕过 --db-record-status 白名单，保证"目标端被外部删除"
	// 这件事一定落库可见（与 lost 的处理方式一致）。
	skipItAs := func(obj object.Object, status sync_db.ObjectStatus, errMsg string) {
		untrackScannedKey(obj.Key())
		if checkpointMgr != nil {
			if restoreMode {
				// 该 key 来自 checkpoint pending/failed；直接重新判门卫后跳过，
				// 必须从 pending 里移除，否则续跑会永远重试同一批 skip 对象。
				checkpointMgr.MarkCompleted(obj.Key())
			} else {
				checkpointMgr.UpdateLastListedKey(prefix, obj)
			}
			if status == sync_db.StatusDstMissing || status == sync_db.StatusSrcUpdated {
				// 未解决的告警必须跨 checkpoint 续跑持续存在；下次续跑会取出来
				// 重新经过 gate 判定（不能只依赖内存计数器）。
				checkpointMgr.AddUnresolvedKey(obj.Key())
			}
		}
		// 立即更新计数器，不能攒批刷新：--max-failure 中止路径走 os.Exit，
		// defer 的批量刷新不会执行，会把未刷新的 skip 误报成 lost。
		skipped.Increment()
		skippedBytes.IncrInt64(obj.Size())
		incrHandled(1)
		if syncDbService != nil {
			// dst_missing / src_updated 绕过 --db-record-status 白名单：这两个状态
			// 默认不在白名单里（默认只留 copied,failed），而它们恰恰是用户最需要
			// 能查出来的——一个意味着目标端被删了没补，一个意味着源端变了没同步。
			if status == sync_db.StatusDstMissing || status == sync_db.StatusSrcUpdated {
				recordModeObject(obj.Key(), obj.Key(), obj.Size(), time.Now(), status, errMsg)
			} else {
				recordSyncObject(syncDbJobID, obj.Key(), obj.Size(), time.Now(), status, errMsg)
			}
		}
	}

	skipIt := func(obj object.Object) {
		skipItAs(obj, sync_db.StatusSkipped, "")
	}

	sendTask := func(obj object.Object) {
		if checkpointMgr != nil {
			if restoreMode {
				checkpointMgr.AddPendingKeyKeepCursor(prefix, obj)
			} else {
				checkpointMgr.AddPendingKey(prefix, obj)
			}
		}
		tasks <- obj
	}

	// gateSend / gateSkipped / gateHeadFailed 统一第二层门卫的三种结局，
	// 让“目标端 listing 里有这个 key”和“listing 里没有、但实时 Head 发现存在”
	// 两条路径走完全相同的裁决与落库逻辑。
	gateSend := func(obj object.Object) {
		if config.CheckAll { // two objects are likely the same
			sendTask(withSize(obj, markChecksum))
		} else {
			sendTask(obj)
		}
	}
	gateSkipped := func(obj object.Object, targetSize int64) {
		if gateBuf != nil && targetSize != 0 {
			RecordSkip(gateBuf, obj, targetSize)
		}
		// 目标端大小与源不一致 = 源目内容已经分叉（目标端被外部改写）。
		// 跳过本身是设计意图，但这件事以前只写进 gate 表的 diff 列、运行时
		// 一条日志都不打，nohup 后台跑完只看到 skipped: N，看不出里面有分叉对象。
		if targetSize != 0 && obj.Size() != targetSize {
			recordGateDiffSkip(obj.Key(), obj.Size(), targetSize)
		}
		skipIt(obj)
	}
	// gateHeadFailed：第二层实时 Head 失败绝不能当成“目标端不存在”，否则会绕过
	// 第二层保护覆盖目标端。按 failed 处理（退出码非 0、明细可查、gate 写 failed），
	// 并写入 checkpoint 的 failed 集合，让续跑一定会重试这个 key。
	gateHeadFailed := func(obj object.Object, headErr error) {
		gateHeadErr := fmt.Errorf("second gate: head destination %s: %w", obj.Key(), headErr)
		logger.Errorf("%s", gateHeadErr)
		if failed != nil {
			failed.Increment()
		}
		if syncDbService != nil {
			recordSyncObject(syncDbJobID, obj.Key(), obj.Size(), time.Now(), sync_db.StatusFailed, gateHeadErr.Error())
		}
		if gateBuf != nil {
			RecordFailure(gateBuf, obj, gateHeadErr, 0)
		}
		if checkpointMgr != nil {
			if restoreMode {
				checkpointMgr.MarkFailed(obj.Key())
			} else {
				checkpointMgr.AddPendingKey(prefix, obj)
				checkpointMgr.MarkFailed(obj.Key())
			}
		}
		untrackScannedKey(obj.Key())
		incrHandled(1)
	}

	for gobj := range srcCh {
		obj := gobj.obj
		if obj == nil {
			return fmt.Errorf("listing failed, stop syncing, waiting for pending ones")
		}

		if !config.Dirs && obj.IsDir() && (!config.Links || !obj.IsSymlink()) {
			if checkpointMgr != nil && !restoreMode {
				checkpointMgr.UpdateLastListedKey(prefix, obj)
			}
			logger.Debug("Ignore directory ", obj.Key())
			continue
		}
		if atomic.LoadInt64(&config.Limit) == 0 {
			return nil
		}

		if dstobj != nil && obj.Key() > dstobj.Key() {
			if handleExtraObject(tasks, dstobj, config, checkpointMgr, prefix) {
				return nil
			}
			dstobj = nil
		}
		if dstobj == nil {
			for dstobj = range dstkeys {
				if dstobj == nil {
					return fmt.Errorf("listing failed, stop syncing, waiting for pending ones")
				}
				if obj.Key() <= dstobj.Key() {
					break
				}
				if handleExtraObject(tasks, dstobj, config, checkpointMgr, prefix) {
					return nil
				}
				dstobj = nil
			}
		}

		// 先处理排序在当前源对象之前的 extra（它们会占用 --limit 名额），
		// 然后才为当前源对象 claim 名额。顺序反过来时，extra 把额度用完会
		// 让已经被扣过额度的源对象永远拿不到任务（记为 lost）。
		if !claimLimit(config) {
			return nil
		}
		incrTotal(1)
		trackScannedKey(obj.Key())

		// ========== 【第一层：DB 快速门卫】==========
		// 必须先完成 src/dst key 对齐和 extra 处理，再做 GateSkip；否则
		// --delete-dst 会把“源被 gate 跳过、但目标实际存在”的对象误删。
		// gate 记录由预取 goroutine 批量查询（gobj.rec），此处零 DB 调用。
		if useFirstGate {
			result := firstGate(obj, gobj.rec, config.ForceUpdate)
			if result == sync_db.GateSkip {
				// 双指针已经对齐：dstobj == nil 表示目标端列表耗尽，
				// obj.Key() < dstobj.Key() 表示目标端没有这个 key——两种都说明
				// 目标端确实不存在该对象，此时 gate 表的 success 记录已过期。
				dstExists := dstobj != nil && obj.Key() == dstobj.Key()
				if dstExists {
					// 目标端有：正常跳过（gate 记录有效），消费掉这个 dst key
					dstobj = nil
					// 计入"未经验证"：mtime+size 双一致时 listing 层面没有任何信号
					// 能区分内容变没变（同长度原地改写查不出来），这个数字收尾要打。
					atomic.AddInt64(&gateFastSkipCount, 1)
					skipIt(obj)
				} else {
					// 目标端没有：不自动补复制——目标端的删除可能是业务上主动的，
					// 复制回来等于复活已删除的数据。只记录 dst_missing（绕过
					// --db-record-status 白名单），让用户查明细表后自行决定是否
					// 用 --force-update 补。dstobj 保持不动：它是目标端更靠后的
					// key，后续 src 对象仍要与它比较。
					atomic.AddInt64(&dstMissingCount, 1)
					skipItAs(obj, sync_db.StatusDstMissing,
						"gate 记录显示上次已同步成功，但目标端对象不存在（可能被外部删除）；未自动复制，如需补回请用 --force-update")
				}
				continue
			}
			if result == sync_db.GateSrcUpdated {
				// 源端 mtime 未变但 size 变了：源端内容被"保留 mtime"的方式覆盖过
				// （cp -p / rsync -t / touch -r / tar 解压 / 原地改写），目标端仍是旧副本。
				// 以前这里直接 GateSkip——连目标端 Head 都不发，源目不一致完全静默。
				//
				// **不自动覆盖**：目标端可能已被应用改写，判错就是静默毁数据。
				// 只写 gate 表 status='src_updated'（保持上次成功同步的 mtime/size，
				// 让告警持续到问题真正被解决）+ 明细表，退出码非 0，
				// 由用户/应用用 --files-from + --force-update 决定是否补。
				//
				// dstobj 处理与 dst_missing 一致：匹配则消费，不匹配则保持不动
				// （它是目标端更靠后的 key，后续 src 对象仍要与它比较）。
				if dstobj != nil && obj.Key() == dstobj.Key() {
					dstobj = nil
				}
				if gateBuf != nil && gobj.rec != nil {
					RecordSrcUpdated(gateBuf, obj, gobj.rec)
				}
				note := "source changed without mtime change; destination not overwritten"
				if gobj.rec != nil {
					note = srcUpdatedNote(gobj.rec.SourceSize, obj.Size(), gobj.rec.SourceMtime)
					recordGateSrcUpdated(obj.Key(), gobj.rec.SourceSize, obj.Size())
				} else {
					recordGateSrcUpdated(obj.Key(), 0, obj.Size())
				}
				skipItAs(obj, sync_db.StatusSrcUpdated, note)
				continue
			}
			// GateMissing / GateNeedSecondGate → 继续走第二层
		}
		// ============================================

		// FIXME: there is a race when source is modified during coping
		if dstobj == nil || obj.Key() < dstobj.Key() {
			if config.Existing {
				skipIt(obj)
				continue
			}
			if gateActive && !config.ForceUpdate {
				// 目标端 listing 快照里没有这个 key，但大桶 listing 可能已经跑了
				// 几小时：应用完全可能在此期间往目标端写了同名对象。门卫模式下
				// 必须实时 Head 一次再裁决，不能直接按“目标端不存在”覆盖新数据。
				liveDst, notExists, headErr := headWithRetry(dst, obj.Key())
				if headErr != nil {
					gateHeadFailed(obj, headErr)
					continue
				}
				if !notExists && liveDst != nil {
					if config.IgnoreExisting {
						skipIt(obj)
						continue
					}
					if secondGate(obj, liveDst, config.ForceUpdate) == ActionSend {
						gateSend(obj)
					} else {
						gateSkipped(obj, liveDst.Size())
					}
					continue
				}
			}
			sendTask(obj)
		} else { // obj.key == dstobj.key
			if config.IgnoreExisting {
				skipIt(obj)
				dstobj = nil
				continue
			}
			if gateActive {
				// 目标端 listing 是运行开始时的快照，大桶 listing 可能持续很久；不能拿它做
				// 「是否覆盖目标端」的最终裁决。这里对通过第一层门卫、且目标端已存在的
				// 对象实时 Head（最多 3 次重试），把实时 mtime/size 交给 secondGate。
				// --force-update 的决策恒为覆盖，不需要额外 Head。
				gateDst := dstobj
				targetSize := dstobj.Size()
				if !config.ForceUpdate {
					liveDst, notExists, headErr := headWithRetry(dst, obj.Key())
					if headErr != nil {
						gateHeadFailed(obj, headErr)
						dstobj = nil
						continue
					}
					if notExists || liveDst == nil {
						if config.Existing {
							dstobj = nil
							skipIt(obj)
							continue
						}
						gateDst = nil
						targetSize = 0
					} else {
						gateDst = liveDst
						targetSize = liveDst.Size()
					}
				}

				// 启用双层门卫：第二层实时门卫裁决（保护目标端被外部修改的新数据）
				action := secondGate(obj, gateDst, config.ForceUpdate)
				if action == ActionSend {
					gateSend(obj)
				} else {
					// 被第二层门卫跳过（目标 mtime 更新，保护目标端）
					gateSkipped(obj, targetSize)
				}
			} else {
				// 未启用门卫：使用 fork 原有的大小/Update 比较逻辑，
				// 保证默认同步语义不被门卫的保护策略改变。
				if config.ForceUpdate ||
					(config.Update && obj.Mtime().Unix() > dstobj.Mtime().Unix()) ||
					(!config.Update && obj.Size() != dstobj.Size()) {
					sendTask(obj)
				} else if config.Update && obj.Mtime().Unix() < dstobj.Mtime().Unix() {
					skipIt(obj)
				} else if config.CheckAll { // two objects are likely the same
					sendTask(withSize(obj, markChecksum))
				} else {
					skipIt(obj)
				}
			}
			dstobj = nil
		}
	}
	if config.DeleteDst {
		if dstobj != nil {
			if handleExtraObject(tasks, dstobj, config, checkpointMgr, prefix) {
				return nil
			}
		}
		for dstobj = range dstkeys {
			if dstobj == nil {
				return fmt.Errorf("listing failed, stop syncing, waiting for pending ones")
			}
			if handleExtraObject(tasks, dstobj, config, checkpointMgr, prefix) {
				return nil
			}
		}
	}
	return nil
}

type rule struct {
	pattern string
	include bool
}

func parseRule(name, p string) rule {
	if runtime.GOOS == "windows" {
		p = strings.ReplaceAll(p, "\\", "/")
	}
	return rule{pattern: p, include: name == "-include"}
}

func parseIncludeRules(args []string) (rules []rule) {
	l := len(args)
	for i, a := range args {
		if strings.HasPrefix(a, "--") {
			a = a[1:]
		}
		if l-1 > i && (a == "-include" || a == "-exclude") {
			if _, err := path.Match(args[i+1], "xxxx"); err != nil {
				logger.Warnf("ignore invalid pattern: %q %q", a, args[i+1])
				continue
			}
			rules = append(rules, parseRule(a, args[i+1]))
		} else if strings.HasPrefix(a, "-include=") || strings.HasPrefix(a, "-exclude=") {
			if s := strings.Split(a, "="); len(s) == 2 && s[1] != "" {
				if _, err := path.Match(s[1], "xxxx"); err != nil {
					logger.Warnf("ignore invalid pattern: %q", a)
					continue
				}
				rules = append(rules, parseRule(s[0], s[1]))
			}
		}
	}
	return
}

// modeRules 返回独立模式（scan / scan-single / flatten）使用的 include/exclude 规则。
// 这些模式在 Sync() 里 early return，早于正常管线给 config.rules 赋值（见 Sync 末尾的
// parseIncludeRules），所以那里 config.rules 恒为空，必须自己从 argv 解析。
func modeRules(config *Config) []rule {
	if len(config.rules) > 0 {
		return config.rules
	}
	return parseIncludeRules(os.Args)
}

// skipScanDir mirrors produce()'s directory handling for scan modes: without
// --dirs, directory entries (including the file backend's root "") are not
// objects and must not show up as missing in --scan / --scan-single results.
func skipScanDir(obj object.Object, config *Config) bool {
	return !config.Dirs && obj.IsDir() && (!config.Links || !obj.IsSymlink())
}

func filterKey(o object.Object, now time.Time, rules []rule, config *Config) bool {
	var ok bool = true
	if !o.IsDir() && !o.IsSymlink() {
		ok = o.Size() >= int64(config.MinSize) && o.Size() <= int64(config.MaxSize)
		if ok && config.MaxAge > 0 {
			ok = o.Mtime().After(now.Add(-config.MaxAge))
		}
		if ok && config.MinAge > 0 {
			ok = o.Mtime().Before(now.Add(-config.MinAge))
		}
		if ok && !config.StartTime.IsZero() {
			ok = o.Mtime().After(config.StartTime)
		}
		if ok && !config.EndTime.IsZero() {
			ok = o.Mtime().Before(config.EndTime)
		}
	}
	if ok {
		if config.MatchFullPath {
			ok = matchFullPath(rules, o.Key())
		} else {
			ok = matchLeveledPath(rules, o.Key())
		}
	}
	return ok
}

func filter(keys <-chan object.Object, rules []rule, config *Config, done <-chan struct{}) <-chan object.Object {
	r := make(chan object.Object)
	now := time.Now()
	go func() {
		defer close(r)
		for o := range keys {
			if o == nil {
				// Telling that the listing has failed
				select {
				case r <- nil:
				case <-done:
				}
				break
			}
			if filterKey(o, now, rules, config) {
				select {
				case r <- o:
				case <-done:
					return
				}
			} else {
				logger.Debugf("exclude %s size: %d, mtime: %s", o.Key(), o.Size(), o.Mtime())
				excluded.Increment()
				excludedBytes.IncrInt64(o.Size())
			}
		}
	}()
	return r
}

func matchTwoStar(p string, s []string) bool {
	if len(s) == 0 {
		return p == "*"
	}
	idx := strings.Index(p, "**")
	if idx == -1 {
		ok, _ := path.Match(p, strings.Join(s, "/"))
		return ok
	}
	ok, _ := path.Match(p[:idx+1], s[0])
	if !ok {
		return false
	}
	for i := 0; i <= len(s); i++ {
		tp := p[idx+1:]
		if i == 0 {
			tp = p[:idx] + p[idx+1:]
		}
		if matchTwoStar(tp, s[i:]) {
			return true
		}
	}
	return false
}

func matchPrefix(p, s []string) bool {
	if len(p) == 0 || len(s) == 0 {
		return len(p) == len(s)
	}
	first := p[0]
	n := len(s)
	switch {
	case first == "***":
		return true
	case strings.Contains(first, "**"):
		for i := 1; i <= n; i++ {
			if matchTwoStar(first, s[:i]) && matchPrefix(p[1:], s[i:]) {
				return true
			}
		}
		return false
	default:
		ok, _ := path.Match(first, s[0])
		return ok && matchPrefix(p[1:], s[1:])
	}
}

func matchSuffix(p, s []string) bool {
	if len(p) == 0 {
		return true
	}
	last := p[len(p)-1]
	if len(s) == 0 {
		return len(p) == 1 && (last == "***" || last == "**")
	}
	prefix := p[:len(p)-1]
	n := len(s)
	switch {
	case last == "***":
		for i := 0; i < n; i++ {
			if matchSuffix(prefix, s[:i]) {
				return true
			}
		}
		return false
	case strings.Contains(last, "**"):
		for i := 0; i < n; i++ {
			if matchTwoStar(last, s[i:]) && matchSuffix(prefix, s[:i]) {
				return true
			}
		}
		return false
	default:
		ok, _ := path.Match(last, s[n-1])
		return ok && matchSuffix(prefix, s[:n-1])
	}
}

func matchFullPath(rules []rule, key string) bool {
	ps := strings.Split(key, "/")
	for _, rule := range rules {
		p := strings.Split(rule.pattern, "/")
		var ok bool
		if p[0] == "" {
			if ps[0] != "" {
				p = p[1:]
			}
			ok = matchPrefix(p, ps)
		} else {
			ok = matchSuffix(p, ps)
		}
		if ok {
			if rule.include {
				break // try next level
			} else {
				return false
			}
		}
	}
	return true
}

// Consistent with rsync behavior, the matching order is adjusted according to the order of the "include" and "exclude" options
func matchLeveledPath(rules []rule, key string) bool {
	parts := strings.Split(key, "/")
	for i := range parts {
		if parts[i] == "" {
			continue
		}
		for _, rule := range rules {
			ps := parts[:i+1]
			p := strings.Split(rule.pattern, "/")
			if i < len(parts)-1 && (p[len(p)-1] == "" || p[len(p)-1] == "***") {
				ps = append(append([]string{}, ps...), "") // don't overwrite parts
			}
			var ok bool
			if p[0] == "" {
				if ps[0] != "" {
					p = p[1:]
				}
				ok = matchPrefix(p, ps)
			} else {
				ok = matchSuffix(p, ps)
			}
			if ok {
				if rule.include {
					break // try next level
				} else {
					return false
				}
			}
		}
	}
	return true
}

func listCommonPrefix(lctx context.Context, store object.ObjectStorage, prefix string, cp chan object.Object, followLink bool, startAfter string, onChildPrefix func(string)) (chan object.Object, error) {
	srckeys := make(chan object.Object, 1000)
	marker := startAfter
	var thisListMaxResults int64 = maxResults
	if strings.HasPrefix(store.String(), "file://") || strings.HasPrefix(store.String(), "nfs://") ||
		strings.HasPrefix(store.String(), "gluster://") || strings.HasPrefix(store.String(), "jfs://") ||
		strings.HasPrefix(store.String(), "hdfs://") || strings.HasPrefix(store.String(), "webdav://") {
		thisListMaxResults = math.MaxInt64
	}

	// 第一次 List 同步执行：这样不支持 delimiter listing 的后端（如某些
	// 对象存储驱动）会真正返回 ErrNotSUP，让 startProducer 按预期退回单线程
	// listing；此前错误在 goroutine 内被转成 nil 哨兵，fallback 永远走不到。
	objs, hasMore, nextToken, err := store.List(lctx, prefix, marker, "", "/", thisListMaxResults, followLink)
	if err != nil {
		if lctx.Err() == nil {
			logger.Errorf("list common prefixes %s: %s", prefix, err)
		}
		return nil, err
	}

	go func() {
		defer close(srckeys)
		for {
			if len(objs) > 0 {
				marker = objs[len(objs)-1].Key()
				for _, o := range objs {
					if o.IsDir() && o.Key() > prefix {
						if cp != nil {
							if onChildPrefix != nil {
								onChildPrefix(o.Key())
							}
							select {
							case cp <- o:
							case <-lctx.Done():
								return
							}
						}
					} else {
						select {
						case srckeys <- o:
						case <-lctx.Done():
							return
						}
					}
				}
			}
			if !hasMore {
				break
			}
			objs, hasMore, nextToken, err = store.List(lctx, prefix, marker, nextToken, "/", thisListMaxResults, followLink)
			if err != nil {
				if lctx.Err() != nil {
					return
				}
				logger.Errorf("list common prefixes %s: %s", prefix, err)
				// 与 listAll 一致：发送 nil 哨兵，让 produce 把 listing 失败当错误中止并标 failed；
				// 不能只打日志就 close channel，否则会以“空目录/部分结果”成功退出 0。
				select {
				case srckeys <- nil:
				case <-lctx.Done():
				}
				return
			}
		}
	}()
	return srckeys, nil
}

// restorePrefixFromCheckpoint restores the pending keys of a prefix from checkpoint and restarts the producer if the listing of the prefix is not done.
// It returns true if the prefix is restored from checkpoint, otherwise false.
func restorePrefixFromCheckpoint(tasks chan<- object.Object, src, dst object.ObjectStorage, prefix string, config *Config, checkpointMgr *CheckpointManager) bool {
	objs, listDone, listDepth, found := checkpointMgr.RestorePrefix(prefix)
	if !found {
		return false
	}
	if objs == nil {
		// Already restored by another goroutine (dedup)
		return true
	}

	logger.Debugf("Restore prefix %q from checkpoint, restoreObjs: %d, listDone: %v", prefix, len(objs), listDone)
	for _, obj := range objs {
		key := obj.Key()
		// 不能把 checkpoint 里的旧 listing 快照直接投给 worker：那样会绕过
		// 第一层/第二层 gate、--ignore-existing、--update 等策略。重新 Head 源
		// 与目标端，经 produce 的完整判定后再决定 skip/send。
		if err := produceSingleObjectAtPrefix(tasks, src, dst, key, prefix, true, config, checkpointMgr); err != nil {
			if os.IsNotExist(err) || errors.Is(err, errDirSuffix) {
				logger.Infof("Pending checkpoint object %q no longer exists on source; clearing it", key)
				checkpointMgr.MarkCompleted(key)
				continue
			}
			logger.Errorf("Failed to re-check checkpoint object %q: %v", key, err)
			if failed != nil {
				failed.Increment()
			}
			if syncDbService != nil {
				recordSyncObject(syncDbJobID, key, obj.Size(), time.Now(), sync_db.StatusFailed, err.Error())
			}
			checkpointMgr.MarkFailed(key)
		}
	}

	if !listDone {
		if err := startProducer(tasks, src, dst, prefix, listDepth, config, checkpointMgr); err != nil {
			logger.Errorf("Failed to restart producer for prefix %s: %v", prefix, err)
			failed.Increment()
		}
	}
	return true
}

// restoreFileFromCheckpoint 恢复 --files-from 单项的状态。与普通前缀恢复不同，
// --files-from 的每一项是精确对象 key，绝不能把它当 prefix 再 listing（否则
// "dir/a" 会被展开成 "dir/a"、"dir/ab"、"dir/abc" 等未列出的对象）。
// 返回 handled=true 表示该项有 checkpoint 状态、调用方不应再走普通 produceSingleObject。
func restoreFileFromCheckpoint(tasks chan<- object.Object, src, dst object.ObjectStorage, key string, config *Config, checkpointMgr *CheckpointManager) (handled bool, err error) {
	objs, listDone, _, found := checkpointMgr.RestorePrefix(key)
	if !found {
		return false, nil
	}
	if objs == nil {
		// Already restored by another goroutine (dedup)
		return true, nil
	}
	logger.Debugf("Restore files-from key %q from checkpoint, restoreObjs: %d, listDone: %v", key, len(objs), listDone)
	for _, obj := range objs {
		if err := produceSingleObjectAtPrefix(tasks, src, dst, obj.Key(), key, true, config, checkpointMgr); err != nil {
			if os.IsNotExist(err) || errors.Is(err, errDirSuffix) {
				logger.Infof("Pending checkpoint object %q no longer exists on source; clearing it", obj.Key())
				checkpointMgr.MarkCompleted(obj.Key())
				continue
			}
			logger.Errorf("Failed to re-check checkpoint object %q: %v", obj.Key(), err)
			if failed != nil {
				failed.Increment()
			}
			if syncDbService != nil {
				recordSyncObject(syncDbJobID, obj.Key(), obj.Size(), time.Now(), sync_db.StatusFailed, err.Error())
			}
			checkpointMgr.MarkFailed(obj.Key())
		}
	}
	if listDone {
		return true, nil
	}
	if len(objs) > 0 {
		// pending/failed 任务已重新入队，该 key 的 listing 阶段可以收尾。
		checkpointMgr.MarkListDone(key)
		return true, nil
	}
	// 中断发生在对象处理前后、尚未 MarkListDone：只按精确 key 处理一次，不 prefix-list。
	if err := produceSingleObject(tasks, src, dst, key, config, checkpointMgr); err != nil {
		return true, err
	}
	return true, nil
}

func produceFromList(tasks chan<- object.Object, src, dst object.ObjectStorage, config *Config, checkpointMgr *CheckpointManager) error {
	f, err := os.Open(config.FilesFrom)
	if err != nil {
		return fmt.Errorf("open %s: %s", config.FilesFrom, err)
	}
	defer f.Close()

	prefixs := make(chan string, config.Threads)
	var wg sync.WaitGroup
	handleFileErr := func(key string, err error) {
		if os.IsNotExist(err) {
			atomic.AddInt64(&ignoreFiles, 1)
			return
		}
		if errors.Is(err, utils.ErrSkipped) {
			return
		}
		logger.Errorf("failed to sync %q from --files-from: %v", key, err)
		if failed != nil {
			failed.Increment()
		}
		if syncDbService != nil {
			recordSyncObject(syncDbJobID, key, 0, time.Now(), sync_db.StatusFailed, err.Error())
		}
	}
	wg.Add(config.Threads)
	for i := 0; i < config.Threads; i++ {
		go func() {
			defer wg.Done()
			for key := range prefixs {
				if !strings.HasSuffix(key, "/") {
					if checkpointMgr != nil {
						handled, err := restoreFileFromCheckpoint(tasks, src, dst, key, config, checkpointMgr)
						if handled {
							if err != nil {
								handleFileErr(key, err)
							}
							listedPrefix.Increment()
							continue
						}
					}
					err := produceSingleObject(tasks, src, dst, key, config, checkpointMgr)
					if err == nil {
						listedPrefix.Increment()
						continue
					}
					if !errors.Is(err, errDirSuffix) {
						handleFileErr(key, err)
						listedPrefix.Increment()
						continue
					}
					// 目录条目（未带尾斜杠）：按旧语义补 "/" 后作为 prefix 同步。
					key += "/"
				}
				// 显式给出的目录/前缀项：允许按 prefix listing（并恢复该 prefix 的
				// checkpoint pending/failed 状态）。只有精确对象 key 才禁止展开成前缀。
				if checkpointMgr != nil && restorePrefixFromCheckpoint(tasks, src, dst, key, config, checkpointMgr) {
					listedPrefix.Increment()
					continue
				}
				logger.Debugf("start listing prefix %s", key)
				if err := startProducer(tasks, src, dst, key, config.ListDepth, config, checkpointMgr); err != nil {
					logger.Errorf("list prefix %s: %s", key, err)
					if failed != nil {
						failed.Increment()
					}
					if syncDbService != nil {
						recordSyncObject(syncDbJobID, key, 0, time.Now(), sync_db.StatusFailed, err.Error())
					}
				}
				listedPrefix.Increment()
			}
		}()
	}

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		key := scanner.Text()
		if key == "" {
			continue
		}
		trimKey := strings.TrimRightFunc(key, unicode.IsSpace)
		if trimKey != key {
			logger.Infof("found a prefix with a space character:%q", key)
		}
		prefixs <- trimKey
	}
	var scanErr error
	if err := scanner.Err(); err != nil {
		scanErr = fmt.Errorf("read %s: %w", config.FilesFrom, err)
		logger.Errorf("%v", scanErr)
	}
	close(prefixs)

	wg.Wait()
	listedPrefix.Done()
	return scanErr
}

var ignoreFiles int64

var errDirSuffix = errors.New("directory entry has no trailing slash")

func produceSingleObject(tasks chan<- object.Object, src, dst object.ObjectStorage, key string, config *Config, checkpointMgr *CheckpointManager) error {
	return produceSingleObjectAtPrefix(tasks, src, dst, key, key, false, config, checkpointMgr)
}

// produceSingleObjectAtPrefix re-evaluates one exact source key through the normal
// produce pipeline (first gate + live destination Head + selection policies). It is
// used by checkpoint restore for pending/failed keys so they are not blindly
// enqueued to workers as stale listing snapshots.
func produceSingleObjectAtPrefix(tasks chan<- object.Object, src, dst object.ObjectStorage, key, prefix string, restoring bool, config *Config, checkpointMgr *CheckpointManager) error {
	obj, err := src.Head(ctx, key)
	if err != nil {
		logger.Warnf("head %s from %s: %s", key, src, err)
		return err
	}
	if obj.IsDir() {
		return errDirSuffix
	}
	var srckeys = make(chan object.Object, 1)
	srckeys <- obj
	close(srckeys)
	if dobj, e := dst.Head(ctx, key); e == nil || os.IsNotExist(e) {
		var dstkeys = make(chan object.Object, 1)
		if dobj != nil {
			dstkeys <- dobj
		}
		close(dstkeys)
		logger.Debugf("produce single key %s", key)
		return produce(tasks, dst, srckeys, dstkeys, config, checkpointMgr, prefix, restoring)
	} else {
		logger.Warnf("head %s from %s: %s", key, dst, e)
		err = e
	}
	return err
}

func restoreFromCheckpoint(tasks chan<- object.Object, src, dst object.ObjectStorage, config *Config, checkpointMgr *CheckpointManager) error {
	var wg sync.WaitGroup
	sem := make(chan struct{}, max(config.Threads, 1))
	prefixes := checkpointMgr.ListPrefixes()
	for _, prefix := range prefixes {
		sem <- struct{}{}
		wg.Add(1)
		go func(prefix string) {
			defer wg.Done()
			defer func() { <-sem }()
			restorePrefixFromCheckpoint(tasks, src, dst, prefix, config, checkpointMgr)
		}(prefix)
	}
	wg.Wait()
	return nil
}

// recheckUnresolvedObjects 在 checkpoint 续跑前重新判定上次留下的 src_updated /
// dst_missing 对象：重新 Head 源/目标并走一遍 produce 的 gate 逻辑，仍然未解决
// 的会重新写入 UnresolvedKeys 并继续让退出码非 0，已解决的（恢复原状、目标补回、
// 源对象删除、或已通过 --force-update 同步）自然从集合中消失。
func recheckUnresolvedObjects(tasks chan<- object.Object, src, dst object.ObjectStorage, keys []string, config *Config, checkpointMgr *CheckpointManager) {
	if len(keys) == 0 {
		return
	}
	logger.Infof("Re-checking %d unresolved object(s) from checkpoint", len(keys))
	for _, key := range keys {
		if err := produceSingleObject(tasks, src, dst, key, config, checkpointMgr); err != nil {
			if os.IsNotExist(err) {
				logger.Infof("unresolved object %q no longer exists on source; clearing it", key)
				continue
			}
			logger.Warnf("Failed to re-check unresolved object %q: %v", key, err)
			if failed != nil {
				failed.Increment()
			}
			if syncDbService != nil {
				recordSyncObject(syncDbJobID, key, 0, time.Now(), sync_db.StatusFailed, err.Error())
			}
			if checkpointMgr != nil {
				checkpointMgr.AddUnresolvedKey(key)
			}
		}
	}
}

func startProducer(tasks chan<- object.Object, src, dst object.ObjectStorage, prefix string, listDepth int, config *Config, checkpointMgr *CheckpointManager) error {
	checkpointMgr.EnsurePrefixState(prefix, listDepth)
	config.concurrentList <- 1
	defer func() {
		<-config.concurrentList
	}()
	if atomic.LoadInt64(&config.Limit) == 1 && len(config.rules) == 0 && config.Start != "" {
		if produceSingleObject(tasks, src, dst, config.Start, config, checkpointMgr) == nil {
			return nil
		}
	}
	if config.ListThreads <= 1 || listDepth <= 0 || config.Start != "" || config.End != "" {
		if config.ListThreads > 1 && listDepth > 0 && (config.Start != "" || config.End != "") {
			logger.Debugf("--start/--end set; using single-threaded listing so range filtering is exact")
		}
		return startSingleProducer(tasks, src, dst, prefix, config, checkpointMgr)
	}

	listCtx, cancelList := context.WithCancel(ctx)
	// 首次 List 都成功前不消费 commonPrefix，避免 source 已经派发子 prefix、
	// dst 才报 ErrNotSUP 时子 producer 已开始复制，随后 fallback 单线程又重复处理。
	dispatchEnabled := make(chan struct{})
	commonPrefix := make(chan object.Object, 1000)
	done := make(chan bool)
	go func() {
		defer close(done)
		var mu sync.Mutex
		processing := make(map[string]bool)
		var wg sync.WaitGroup
		defer wg.Wait()
		select {
		case <-dispatchEnabled:
		case <-listCtx.Done():
			return
		}
		for c := range commonPrefix {
			mu.Lock()
			if processing[c.Key()] {
				mu.Unlock()
				continue
			}
			processing[c.Key()] = true
			mu.Unlock()

			if len(config.rules) > 0 && !matchLeveledPath(config.rules, c.Key()) {
				logger.Infof("exclude prefix %s", c.Key())
				continue
			}
			if c.Key() < config.Start {
				logger.Infof("ignore prefix %s", c.Key())
				continue
			}
			if config.End != "" && c.Key() > config.End {
				logger.Infof("ignore prefix %s", c.Key())
				continue
			}
			wg.Add(1)
			go func(prefix string) {
				defer wg.Done()
				// In the produceFromList, only the top-level prefix from the file gets restored.
				// Child prefixes in the checkpoint must be restored here, otherwise their pending/failed keys are lost.
				if restorePrefixFromCheckpoint(tasks, src, dst, prefix, config, checkpointMgr) {
					return
				}
				err := startProducer(tasks, src, dst, prefix, listDepth-1, config, checkpointMgr)
				if err != nil {
					logger.Errorf("list prefix %s: %s", prefix, err)
					failed.Increment()
				}
			}(c.Key())
		}
	}()

	var srckeys, dstkeys <-chan object.Object
	// cleanup 必须在 produce 返回后执行（包括出错提前返回）：
	// 先取消本轮 listCtx，让 listCommonPrefix 的挂起 List/发送尽快退出；
	// 再排空原始 channel，让发送方能够正常结束；
	// 再关闭 commonPrefix 让分发 goroutine 退出，并等待其子 prefix goroutine。
	// 释放 concurrentList 令牌放在等待 done 之前，否则子 prefix 可能拿不到令牌而死锁。
	cleanup := func() {
		cancelList()
		if srckeys != nil {
			for range srckeys {
			}
		}
		if dstkeys != nil {
			for range dstkeys {
			}
		}
		close(commonPrefix)
		<-config.concurrentList
		<-done
		config.concurrentList <- 1
	}

	startAfter := checkpointMgr.GetLastListedKey(prefix)

	var onChildPrefix func(string)
	if checkpointMgr != nil {
		onChildPrefix = func(key string) {
			if (len(config.rules) == 0 || matchLeveledPath(config.rules, key)) &&
				key >= config.Start &&
				(config.End == "" || key <= config.End) {
				checkpointMgr.RegisterChildPrefix(key, listDepth-1)
			}
		}
	}

	var err error
	srckeys, err = listCommonPrefix(listCtx, src, prefix, commonPrefix, !config.Links, startAfter, onChildPrefix)
	if err == utils.ErrNotSUP {
		cleanup()
		return startSingleProducer(tasks, src, dst, prefix, config, checkpointMgr)
	} else if err != nil {
		cleanup()
		return fmt.Errorf("list %s with delimiter: %s", src, err)
	}
	var dcp chan object.Object
	if config.DeleteDst {
		dcp = commonPrefix // search common prefix in dst
	}
	if config.ForceUpdate {
		t := make(chan object.Object)
		close(t)
		dstkeys = t
	} else {
		dstkeys, err = listCommonPrefix(listCtx, dst, prefix, dcp, !config.Links, startAfter, nil)
		if err == utils.ErrNotSUP {
			cleanup()
			return startSingleProducer(tasks, src, dst, prefix, config, checkpointMgr)
		} else if err != nil {
			cleanup()
			return fmt.Errorf("list %s with delimiter: %s", dst, err)
		}
	}
	// sync returned objects
	close(dispatchEnabled)
	err = produce(tasks, dst, srckeys, dstkeys, config, checkpointMgr, prefix)
	cleanup()
	return err
}

// scanSingle lists a single bucket and records object metadata via ListObjects (no Head calls).
// config.FullKey 为 true 时记录完整 key（含 URL 前缀），否则记录相对前缀的 key。
// formatMtime formats mtime for CSV output; zero time yields an empty string.
func formatMtime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Format("2006-01-02 15:04:05")
}

func scanSingle(src object.ObjectStorage, config *Config) (retErr error) {
	var total int64
	startTime := time.Now()
	defer func() {
		if syncDbService == nil {
			return
		}
		closeErr := syncDbService.Close()
		status := sync_db.JobCompleted
		if retErr != nil || closeErr != nil {
			status = sync_db.JobFailed
		}
		if err := syncDbService.EndJob(syncDbJobID, sync_db.JobInfo{
			ID:           syncDbJobID,
			Status:       status,
			EndTime:      time.Now(),
			TotalObjects: total,
		}); err != nil && retErr == nil {
			retErr = fmt.Errorf("scan-single: end db job: %w", err)
		}
		if closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("scan-single: failed to flush DB audit records: %w", closeErr)
		}
	}()

	srcObjects, err := listAll(ctx, src, "", config.Start, config.End, true, true)
	if err != nil {
		return fmt.Errorf("list source: %w", err)
	}

	rules := modeRules(config)
	keyPrefix := ""
	if config.FullKey {
		keyPrefix = object.GetPrefix(src)
	}

	writeCSV("source_key", "size", "storage_class", "source_mtime")

	for obj := range srcObjects {
		if obj == nil {
			// listAll 在 listing 失败（如 key 乱序）时发送 nil 哨兵；
			// 与 scanOnly 保持一致：显式报错，而不是把不完整的结果标记为 completed。
			return fmt.Errorf("listing source failed, scanned only %d objects", total)
		}
		// scan 模式以前完全不过滤，--include/--exclude/--max-size/--max-age/... 全部静默失效，
		// 结果里混着本该排除的对象。这里与正常同步路径（produce 里的 filter）保持一致。
		if !filterKey(obj, startTime, rules, config) {
			continue
		}
		if skipScanDir(obj, config) {
			continue
		}
		total++
		key := keyPrefix + obj.Key()
		if syncDbService != nil {
			_ = syncDbService.RecordObject(sync_db.ObjectRecord{
				JobID:        syncDbJobID,
				SourceKey:    key,
				Size:         obj.Size(),
				StorageClass: obj.StorageClass(),
				SourceMtime:  obj.Mtime(),
			})
		}
		writeCSV(key, fmt.Sprintf("%d", obj.Size()), obj.StorageClass(), formatMtime(obj.Mtime()))

		if total%10000 == 0 {
			logger.Infof("Scanned %d objects...", total)
		}
	}

	if err := csvError(); err != nil {
		return err
	}
	logger.Infof("Single scan complete: %d objects in %s (%.0f objects/s)", total, time.Since(startTime), float64(total)/time.Since(startTime).Seconds())
	return nil
}

// scanOnlyCSV compares source and destination objects and writes results to CSV only (no DB).
// 与 scanOnly 相同的双 List 归并对比，零 Head 调用；mtime 直接取自 List 返回的 LastModified。
func scanOnlyCSV(src, dst object.ObjectStorage, config *Config) error {
	srcObjects, err := listAll(ctx, src, "", config.Start, config.End, true, true)
	if err != nil {
		return fmt.Errorf("list source: %w", err)
	}
	dstObjects, err := listAll(ctx, dst, "", config.Start, config.End, true, true)
	if err != nil {
		return fmt.Errorf("list destination: %w", err)
	}
	writeCSV("source_key", "size", "status", "source_mtime", "target_mtime")

	var total int64
	startTime := time.Now()
	rules := modeRules(config)
	write := func(key string, size int64, status sync_db.ObjectStatus, srcMtime, dstMtime time.Time) {
		writeCSV(key, fmt.Sprintf("%d", size), string(status), formatMtime(srcMtime), formatMtime(dstMtime))
	}

	var scanErr error
	pull := func(ch <-chan object.Object, name string) (object.Object, bool) {
		for {
			o, ok := <-ch
			if !ok {
				return nil, false
			}
			if o == nil {
				scanErr = fmt.Errorf("listing %s failed", name)
				return nil, false
			}
			// 两端用同一套规则过滤，与正常同步路径（produce 里的 filter）保持一致；
			// 以前 scan 模式完全不过滤，include/exclude/size/age 全部静默失效。
			if !filterKey(o, startTime, rules, config) {
				continue
			}
			if skipScanDir(o, config) {
				continue
			}
			return o, true
		}
	}

	srcObj, srcOK := pull(srcObjects, "source")
	dstObj, dstOK := pull(dstObjects, "destination")
	for srcOK || dstOK {
		if scanErr != nil {
			break
		}
		switch {
		case !srcOK:
			write(dstObj.Key(), dstObj.Size(), sync_db.StatusExtra, time.Time{}, dstObj.Mtime())
			dstObj, dstOK = pull(dstObjects, "destination")
		case !dstOK:
			total++
			write(srcObj.Key(), srcObj.Size(), sync_db.StatusMissing, srcObj.Mtime(), time.Time{})
			srcObj, srcOK = pull(srcObjects, "source")
		case srcObj.Key() < dstObj.Key():
			total++
			write(srcObj.Key(), srcObj.Size(), sync_db.StatusMissing, srcObj.Mtime(), time.Time{})
			srcObj, srcOK = pull(srcObjects, "source")
		case srcObj.Key() > dstObj.Key():
			write(dstObj.Key(), dstObj.Size(), sync_db.StatusExtra, time.Time{}, dstObj.Mtime())
			dstObj, dstOK = pull(dstObjects, "destination")
		default:
			total++
			if srcObj.Size() == dstObj.Size() {
				write(srcObj.Key(), srcObj.Size(), sync_db.StatusMatches, srcObj.Mtime(), dstObj.Mtime())
			} else {
				write(srcObj.Key(), srcObj.Size(), sync_db.StatusDiffers, srcObj.Mtime(), dstObj.Mtime())
			}
			srcObj, srcOK = pull(srcObjects, "source")
			dstObj, dstOK = pull(dstObjects, "destination")
		}
	}
	if scanErr != nil {
		return scanErr
	}
	if err := csvError(); err != nil {
		return err
	}
	logger.Infof("Scan complete: %d objects written to CSV", total)
	return nil
}

// scanOnly compares source and destination objects without copying, recording results to db.
// 双 List 归并对比：src/dst 均按 key 字典序流式列出，双指针推进，全程零 Head 调用，
// 速度与 --scan-single 同量级（仅多目标端一遍 List）。
func scanOnly(src, dst object.ObjectStorage, config *Config) (retErr error) {
	var total, matches, differs, missing, extras int64
	startTime := time.Now()
	defer func() {
		if syncDbService == nil {
			return
		}
		closeErr := syncDbService.Close()
		status := sync_db.JobCompleted
		if retErr != nil || closeErr != nil {
			status = sync_db.JobFailed
		}
		if err := syncDbService.EndJob(syncDbJobID, sync_db.JobInfo{
			ID:             syncDbJobID,
			Status:         status,
			EndTime:        time.Now(),
			TotalObjects:   total,
			CopiedObjects:  matches,
			SkippedObjects: differs,
			FailedObjects:  0,
			DeletedObjects: missing,
		}); err != nil && retErr == nil {
			retErr = fmt.Errorf("scan: end db job: %w", err)
		}
		if closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("scan: failed to flush DB audit records: %w", closeErr)
		}
	}()

	srcObjects, err := listAll(ctx, src, "", config.Start, config.End, true, true)
	if err != nil {
		return fmt.Errorf("list source: %w", err)
	}
	dstObjects, err := listAll(ctx, dst, "", config.Start, config.End, true, true)
	if err != nil {
		return fmt.Errorf("list destination: %w", err)
	}

	rules := modeRules(config)

	writeCSV("source_key", "size", "status", "source_mtime", "target_mtime")

	record := func(key string, size int64, status sync_db.ObjectStatus, isExtra bool, srcMtime, dstMtime time.Time) {
		rec := sync_db.ObjectRecord{
			JobID:       syncDbJobID,
			Size:        size,
			Status:      status,
			SourceMtime: srcMtime,
			TargetMtime: dstMtime,
			StartTime:   startTime,
			EndTime:     time.Now(),
		}
		if isExtra {
			rec.TargetKey = key
		} else {
			rec.SourceKey = key
			rec.TargetKey = key
		}
		if syncDbService != nil {
			_ = syncDbService.RecordObject(rec)
		}
		writeCSV(key, fmt.Sprintf("%d", size), string(status), formatMtime(srcMtime), formatMtime(dstMtime))
	}

	// pull 从已排序的 channel 读取下一个对象；channel 关闭返回 ok=false，
	// 收到 nil 表示 listing 失败，记录到 scanErr 后停止。
	var scanErr error
	pull := func(ch <-chan object.Object, name string) (object.Object, bool) {
		for {
			o, ok := <-ch
			if !ok {
				return nil, false
			}
			if o == nil {
				scanErr = fmt.Errorf("listing %s failed", name)
				return nil, false
			}
			// 两端用同一套规则过滤，与正常同步路径（produce 里的 filter）保持一致；
			// 以前 scan 模式完全不过滤，include/exclude/size/age 全部静默失效。
			if !filterKey(o, startTime, rules, config) {
				continue
			}
			if skipScanDir(o, config) {
				continue
			}
			return o, true
		}
	}

	srcObj, srcOK := pull(srcObjects, "source")
	dstObj, dstOK := pull(dstObjects, "destination")
	for srcOK || dstOK {
		if scanErr != nil {
			break
		}
		switch {
		case !srcOK:
			extras++
			record(dstObj.Key(), dstObj.Size(), sync_db.StatusExtra, true, time.Time{}, dstObj.Mtime())
			dstObj, dstOK = pull(dstObjects, "destination")
		case !dstOK:
			total++
			missing++
			record(srcObj.Key(), srcObj.Size(), sync_db.StatusMissing, false, srcObj.Mtime(), time.Time{})
			srcObj, srcOK = pull(srcObjects, "source")
		case srcObj.Key() < dstObj.Key():
			total++
			missing++
			record(srcObj.Key(), srcObj.Size(), sync_db.StatusMissing, false, srcObj.Mtime(), time.Time{})
			srcObj, srcOK = pull(srcObjects, "source")
		case srcObj.Key() > dstObj.Key():
			extras++
			record(dstObj.Key(), dstObj.Size(), sync_db.StatusExtra, true, time.Time{}, dstObj.Mtime())
			dstObj, dstOK = pull(dstObjects, "destination")
		default:
			total++
			if srcObj.Size() == dstObj.Size() {
				matches++
				record(srcObj.Key(), srcObj.Size(), sync_db.StatusMatches, false, srcObj.Mtime(), dstObj.Mtime())
			} else {
				differs++
				record(srcObj.Key(), srcObj.Size(), sync_db.StatusDiffers, false, srcObj.Mtime(), dstObj.Mtime())
			}
			srcObj, srcOK = pull(srcObjects, "source")
			dstObj, dstOK = pull(dstObjects, "destination")
		}
		if total%10000 == 0 && total > 0 {
			logger.Infof("Scanned %d objects (matches: %d, differs: %d, missing: %d, extra: %d)",
				total, matches, differs, missing, extras)
		}
	}
	if scanErr != nil {
		return scanErr
	}

	if err := csvError(); err != nil {
		return err
	}
	logger.Infof("Scan complete: %d objects (matches: %d, differs: %d, missing: %d, extra: %d) in %s",
		total, matches, differs, missing, extras, time.Since(startTime))
	return nil
}

// resetPerRunState clears all package-level state that is initialized from a
// Config/run. Sync is not safe for concurrent calls, but callers (tests,
// embedded use, retry loops) do invoke it repeatedly in one process; without
// this reset, progress bars, DB/CSV handles, limiter, delayed-delete lists,
// and per-run counters from the previous call leak into the next run.
func resetPerRunState(config *Config) {
	preserveMeta = config.PreserveMeta
	transformMeta = config.TransformMeta
	totalHandled.Store(0)
	atomic.StoreInt64(&ignoreFiles, 0)
	// 进度条指针不能在这里置 nil：上一次 Sync 遗留的 goroutine 可能还在用它们
	// （置 nil 会 panic，直接赋值会与遗留 goroutine 的读取数据竞争）。
	// 始终创建的那几个 bar 每轮都会被重新创建；只有按开关创建的这几个可能残留，
	// 这里把残留 bar 的计数清零即可（mpb 内部是原子操作）。
	for _, b := range []*utils.Bar{checked, checkedBytes, deleted, failed, listedPrefix} {
		if b != nil {
			b.SetCurrent(0)
		}
	}
	limiter.Store(nil)
	outputCSV = nil
	outputCSVFile = nil
	csvWriteErr = nil
	// object 包的全局开关同样可能被遗留 goroutine 读取：只在值确实需要变化时写。
	if object.TryCFR {
		object.TryCFR = false
	}
	if config.Inplace {
		if !object.PutInplace {
			object.PutInplace = true
		}
	} else if object.PutInplace {
		object.PutInplace = false
	}

	scannedKeys = sync.Map{}
	atomic.StoreInt64(&scannedKeysCount, 0)
	atomic.StoreInt64(&dstMissingCount, 0)
	atomic.StoreInt64(&gateDiffSkipCount, 0)
	gateDiffSkipMu.Lock()
	gateDiffSkipSamples = nil
	gateDiffSkipMu.Unlock()
	atomic.StoreInt64(&gateSrcUpdatedCount, 0)
	gateSrcUpdatedMu.Lock()
	gateSrcUpdatedSamples = nil
	gateSrcUpdatedMu.Unlock()
	atomic.StoreInt64(&gateFastSkipCount, 0)

	dstDelayDelMu.Lock()
	dstDelayDel = nil
	dstDelayDelMu.Unlock()
	srcDelayDelMu.Lock()
	srcDelayDel = nil
	srcDelayDelMu.Unlock()
}

// Sync syncs all the keys between to object storage
func Sync(src, dst object.ObjectStorage, config *Config) (retErr error) {
	if config.CheckAll && config.Update {
		return fmt.Errorf("--check-all cannot be used with --update: --check-all must verify every object against the checksum; --update could skip a newer destination before checksum verification")
	}
	if config.ListThreads < 0 {
		return fmt.Errorf("--list-threads must be >= 1, got %d", config.ListThreads)
	}
	if config.ListThreads == 0 {
		// 兼容直接调用 Sync 的库调用方（CLI 会对显式 --list-threads 0 报错）；
		// 0 不能让 concurrentList 变成无缓冲 channel，否则 startProducer 第一次
		// 发送 concurrentList <- 1 就永久阻塞。
		config.ListThreads = 1
	}
	if config.EnableCheckpoint && config.CheckpointInterval <= 0 {
		return fmt.Errorf("--checkpoint-interval must be > 0 when --enable-checkpoint is set, got %s", config.CheckpointInterval)
	}
	resetPerRunState(config)
	// Sync() 自己（或测试）装配的 DB service 在返回后不再属于本次调用；
	// 清掉指针，避免下一次没有 --db 的调用误用上一次的 job/service。
	// 这个 defer 在 syncExitFunc/scan defer 之后执行（LIFO），不会提前掐断
	// 收尾阶段的明细 flush/EndJob。
	defer func() {
		syncDbService = nil
		syncDbJobID = ""
	}()

	if config.DbDSN != "" && (config.Manager != "" || len(config.Workers) > 0) {
		// 多进程模式下每个进程都会独立生成 job ID、建自己的明细表；worker 还总会把
		// 自己的 job 标 completed。与其产出互相矛盾的审计数据，不如明确拒绝该组合。
		return fmt.Errorf("--db cannot be combined with --worker/--manager: database auditing is per-process and does not aggregate across workers")
	}

	// Init CSV output if configured
	if config.OutputFile != "" {
		f, err := os.Create(config.OutputFile)
		if err != nil {
			return fmt.Errorf("create output file: %w", err)
		}
		outputCSVFile = f
		outputCSV = csv.NewWriter(f)
	}
	defer func() {
		if outputCSV == nil {
			return
		}
		outputCSV.Flush()
		if err := outputCSV.Error(); err != nil && retErr == nil {
			retErr = fmt.Errorf("failed to flush CSV output %s: %w", config.OutputFile, err)
		}
		if err := outputCSVFile.Close(); err != nil && retErr == nil {
			retErr = fmt.Errorf("failed to close CSV output %s: %w", config.OutputFile, err)
		}
		outputCSV = nil
		outputCSVFile = nil
	}()

	// Initialize db service if configured
	if config.DbDSN != "" {
		cfg, err := sync_db.ParseDbDSN(config.DbDSN)
		if err != nil {
			logger.Errorf("Failed to parse db url: %v", err)
		} else {
			svc, err := sync_db.NewMySQLService(cfg, config.Scan, config.ScanSingle)
			if err != nil {
				// 权限不足属于配置问题：--db 账号本来就该能建库建表，
				// 没有权限就直接失败，不能"记不了明细也照跑"。
				// 注意：只是「没有建库权限」不会走到这里——库已存在且账号可访问时
				// db 包会打一条 WARNING 后继续（见 ensureDatabase）。
				if sync_db.IsPrivilegeError(err) {
					return fmt.Errorf("--db account lacks the privileges needed to create the sync databases/tables, and the existing ones are not usable by it either: %w", err)
				}
				logger.Errorf("Failed to connect to db: %v", err)
			} else {
				syncDbService = sync_db.NewAsyncDbService(svc)
				syncDbJobID = sync_db.GenerateJobID(dst.String(), time.Now())
				logger.Infof("Syncing to db with job ID: %s", syncDbJobID)
				statusSet, err := parseDbRecordStatus(config.DbRecordStatus, config.Scan || config.ScanSingle)
				if err != nil {
					syncDbService.Close()
					syncDbService = nil
					return fmt.Errorf("invalid --db-record-status: %w", err)
				}
				dbRecordStatusSet = statusSet
				logger.Debugf("DB record status filter: %v", config.DbRecordStatus)
			}
		}
	}

	// ---- 双层门卫初始化 ----
	// --gate 三态：
	//   auto（默认）随 --db 自动启用；初始化失败只告警并降级，收尾再打一条 NOT active 告警。
	//   on         门卫是硬要求：配置不适用或初始化失败都直接失败，不允许静默降级。
	//   off        明确不用门卫，只保留 --db 明细表。
	// 门卫初始化在 StartJob 之前，此刻还没有任何 job 行或明细记录，提前失败只需关掉 db 服务。
	abortBeforeRun := func(err error) error {
		if syncDbService != nil {
			syncDbService.Close()
			syncDbService = nil
		}
		return err
	}
	gateMode := strings.ToLower(strings.TrimSpace(config.GateMode))
	switch gateMode {
	case "", "auto", "on", "off":
	default:
		return abortBeforeRun(fmt.Errorf("invalid --gate %q: want auto, on or off", config.GateMode))
	}
	// The Head-driven standalone mode (flatten) and the scan modes bypass the
	// listing merge join entirely, so they never produce gate records; initializing the
	// gate for them would only create an unused table.
	gateBaseApplicable := config.DbDSN != "" && !config.Scan && !config.ScanSingle && !config.Flatten
	// --check-all 必须逐对象校验；若 gate 参与跳过决策，第一层 GateSkip 和第二层
	// ActionSkip 都会让未变对象根本不进入校验。因此 --check-all 下自动关闭 gate，
	// 让本轮走与 --gate=off 相同的“无门卫”比较/校验逻辑。
	gateApplicable := gateBaseApplicable && !config.CheckAll
	if gateMode == "on" {
		if config.DbDSN == "" {
			return abortBeforeRun(fmt.Errorf("--gate=on requires --db"))
		}
		if config.CheckAll && gateBaseApplicable {
			return abortBeforeRun(fmt.Errorf("--gate=on is not supported with --check-all: --check-all verifies every object and cannot be short-circuited by the two-layer gate"))
		}
		if !gateApplicable {
			return abortBeforeRun(fmt.Errorf("--gate=on is not supported with --scan/--scan-single/--flatten: those modes never produce gate records"))
		}
	}
	if config.CheckAll && gateBaseApplicable && gateMode != "off" {
		logger.Infof("Two-layer gate disabled by --check-all; running without gate so checksum verification is not short-circuited")
	}
	if gateMode == "off" {
		if gateApplicable {
			logger.Infof("Two-layer gate disabled by --gate=off; every object will be checked against the destination")
		}
	}
	// gateWanted 记录"本次运行本应有门卫"，用于收尾时区分
	// "没开门卫是配置使然" 与 "想开门卫但初始化失败被静默降级"。
	gateWanted := gateApplicable && gateMode != "off"
	if gateWanted {
		table := sync_db.ResolveGateTableName(src.String(), dst.String())
		gs, err := sync_db.NewGateService(config.DbDSN, table)
		if err != nil {
			// 权限不足一律致命（即使 --gate=auto）：门卫的库和表都由程序自己建、
			// 记录也要自己写，账号做不到就是配置问题，静默降级成"没有门卫"只会让人
			// 以为门卫在工作。库已存在且账号可访问时，缺建库权限不会走到这里。
			if sync_db.IsPrivilegeError(err) {
				return abortBeforeRun(fmt.Errorf("--db account lacks the privileges needed to create or write the gate database/table in %s: %w", sync_db.GateDatabase(), err))
			}
			if gateMode == "on" {
				return abortBeforeRun(fmt.Errorf("--gate=on: failed to init gate service: %w", err))
			}
			logger.Warnf("Failed to init gate service: %v, falling back to no gate", err)
		} else {
			gateSvc = gs
			defer gs.Close()
			gateBuf = NewGateRecordBuffer(gs, 500, time.Second)
			logger.Infof("Two-layer gate enabled with table: %s (database: %s)", table, sync_db.GateDatabase())
		}
	}
	// ------------------------
	defer func() {
		if gateBuf != nil {
			if err := gateBuf.Close(); err != nil {
				logger.Warnf("Failed to flush gate records: %v", err)
			} else {
				logger.Infof("Gate records flushed to DB")
			}
			saved, dropped := gateBuf.Stats()
			logger.Infof("Gate records: %d saved, %d dropped", saved, dropped)
			if dropped > 0 {
				logger.Warnf("Two-layer gate dropped %d record(s) because the DB write failed — those objects keep no gate record, so the next run re-checks them against the destination.", dropped)
			}
			// 不变量：每条 copied 都会走 RecordSuccess 入缓冲，Close 时要么落库要么计入 dropped。
			// 三者同时为"copied>0 / saved=0 / dropped=0"说明记录根本没进缓冲，gate 表会一直是空的。
			if saved == 0 && dropped == 0 && copied.Current() > 0 {
				logger.Warnf("Two-layer gate was active but wrote no records while %d object(s) were copied — the gate table stays empty, so the next run re-checks every object against the destination.", copied.Current())
			}
		} else if gateWanted {
			logger.Warnf("Two-layer gate was NOT active for this run — every object fell back to destination Head checks. Look for an earlier 'Failed to init gate service' warning for the cause.")
		}
		gateBuf = nil
		gateSvc = nil
		dbRecordStatusSet = nil
	}()

	// Scan-single mode: list one bucket, record metadata via ListObjects only
	if config.ScanSingle {
		if syncDbService == nil && outputCSV == nil {
			return fmt.Errorf("--scan-single requires --db or --output")
		}
		if syncDbService != nil {
			if err := syncDbService.StartJob(sync_db.JobInfo{
				ID:        syncDbJobID,
				SrcURL:    src.String(),
				StartTime: time.Now(),
				Status:    sync_db.JobRunning,
			}); err != nil {
				return fmt.Errorf("failed to start single scan: %w", err)
			}
		}
		if syncDbService != nil || outputCSV != nil {
			defer installSignalHandler(nil)()
		}
		return scanSingle(src, config)
	}

	// Scan-only mode: compare without copying
	if config.Scan {
		if syncDbService == nil && outputCSV == nil {
			return fmt.Errorf("--scan requires --db or --output")
		}
		if syncDbService == nil {
			return scanOnlyCSV(src, dst, config)
		}
		if err := syncDbService.StartJob(sync_db.JobInfo{
			ID:        syncDbJobID,
			SrcURL:    src.String(),
			DstURL:    dst.String(),
			StartTime: time.Now(),
			Status:    sync_db.JobRunning,
		}); err != nil {
			return fmt.Errorf("failed to start scan db job: %w", err)
		}
		if syncDbService != nil || outputCSV != nil {
			defer installSignalHandler(nil)()
		}
		return scanOnly(src, dst, config)
	}

	// Flatten mode: copy everything to the destination root by basename.
	// Head-driven, so it also bypasses the listing merge join.
	if config.Flatten {
		logger.Infof("Running flatten mode...")
		if syncDbService != nil {
			if err := syncDbService.StartJob(sync_db.JobInfo{
				ID:        syncDbJobID,
				SrcURL:    src.String(),
				DstURL:    dst.String(),
				StartTime: time.Now(),
				Status:    sync_db.JobRunning,
			}); err != nil {
				return fmt.Errorf("failed to start flatten db job: %w", err)
			}
		}
		if syncDbService != nil || outputCSV != nil {
			defer installSignalHandler(nil)()
		}
		return flattenOnly(src, dst, config)
	}

	// Start db job for normal sync
	if syncDbService != nil {
		if err := syncDbService.StartJob(sync_db.JobInfo{
			ID:        syncDbJobID,
			SrcURL:    src.String(),
			DstURL:    dst.String(),
			StartTime: time.Now(),
			Status:    sync_db.JobRunning,
		}); err != nil {
			return fmt.Errorf("failed to start sync db job: %w", err)
		}
	}

	var checkpointMgr *CheckpointManager
	var checkpoint *Checkpoint
	var unresolvedKeys []string
	var uploads multipartUploads
	var workerUploads *workerMultipartUploads

	if config.EnableCheckpoint {
		if config.Dry {
			// dry-run 不得读写或删除 checkpoint；尤其不能因为一次预览删掉之前
			// 真实运行留下的断点。--dry 下按完整的只读源端扫描执行。
			logger.Infof("--dry: checkpoint is disabled for this run (existing checkpoints are not read, written, or deleted)")
		} else if config.Manager == "" {
			checkpointMgr = NewCheckpointManager(src, dst, config)
			uploads = checkpointMgr
			if config.CheckpointForceReset {
				if err := checkpointMgr.DeleteCheckpoint(); err != nil && !errors.Is(err, os.ErrNotExist) {
					logger.Warnf("Failed to delete existing checkpoint: %v", err)
				}
				checkpointMgr.Reset(config)
				logger.Infof("Force reset checkpoint, starting fresh")
			} else if ckpt, err := checkpointMgr.Load(); err == nil {
				if checkpointMgr.ValidateConfig(config) {
					// 续跑只恢复待办状态（prefix / pending / failed / multipart），不回填上一轮计数：
					// unresolved / pending / failed 会被重新处理，若再回填旧计数，Found、skipped、copied
					// 等会被重复累加（例如 2 个实际对象续跑时打印 Found: 4）。每轮 job 的计数按本轮
					// 实际处理的对象独立统计；在周期保存启动前清掉旧 Stats，避免上一轮数字被带回。
					ckpt.Stats = CheckpointStats{}
					hasResumeState := len(ckpt.PrefixState) > 0 || len(ckpt.MultipartUploads) > 0 || len(ckpt.SrcDelayDel) > 0 || len(ckpt.DstDelayDel) > 0
					if hasResumeState {
						checkpoint = ckpt
						atomic.StoreInt64(&config.Limit, ckpt.Config.Limit)
						ckpt.Config = config
						if len(ckpt.SrcDelayDel) > 0 {
							logger.Infof("Checkpoint has %d pending deletes in source", len(ckpt.SrcDelayDel))
							srcDelayDelMu.Lock()
							srcDelayDel = append([]string(nil), ckpt.SrcDelayDel...)
							srcDelayDelMu.Unlock()
						}
						if len(ckpt.DstDelayDel) > 0 {
							dstDelayDelMu.Lock()
							dstDelayDel = append([]string(nil), ckpt.DstDelayDel...)
							dstDelayDelMu.Unlock()
						}
						logger.Infof("Loaded checkpoint from %s", ckpt.UpdatedAt.Format(time.RFC3339))
					} else {
						logger.Infof("Loaded empty checkpoint, starting fresh")
					}
					if len(ckpt.UnresolvedKeys) > 0 {
						keys := checkpointMgr.TakeUnresolvedKeys()
						if hasResumeState {
							// 续跑不会重列 LastListedKey 之前的对象，必须显式重判这些 key，
							// 否则上一轮的 src_updated / dst_missing 告警会消失。
							unresolvedKeys = keys
							logger.Infof("Checkpoint has %d unresolved object(s) to re-check", len(keys))
						} else {
							// 没有待续的 prefix/multipart 状态时，下面会从配置起点重新全量
							// listing；fresh scan 本身会通过 gate 重新发现这些对象。
							logger.Infof("Checkpoint had %d unresolved object(s); the fresh scan will re-check them", len(keys))
						}
					}
				} else {
					logger.Warnf("Checkpoint config mismatch, starting fresh")
					checkpointMgr.Reset(config)
				}
			} else {
				if !errors.Is(err, os.ErrNotExist) {
					logger.Warnf("Failed to load checkpoint: %v", err)
				} else {
					logger.Infof("No checkpoint found, starting fresh")
				}
			}

			checkpointMgr.StartPeriodicSave(config.CheckpointInterval)
		} else {
			workerUploads = newWorkerMultipartUploads()
			uploads = workerUploads
		}
	}

	if strings.HasPrefix(src.String(), "file://") && strings.HasPrefix(dst.String(), "file://") {
		major, minor := utils.GetKernelVersion()
		// copy_file_range() system call first appeared in Linux 4.5, and reworked in 5.3
		// Go requires kernel >= 5.3 to use copy_file_range(), see:
		// https://github.com/golang/go/blob/go1.17.11/src/internal/poll/copy_file_range_linux.go#L58-L66
		if major > 5 || (major == 5 && minor >= 3) {
			d1 := utils.GetDev(src.String()[7:]) // remove prefix "file://"
			d2 := utils.GetDev(dst.String()[7:])
			if d1 != -1 && d1 == d2 {
				object.TryCFR = true
			}
		}
	}

	if config.Inplace {
		object.PutInplace = true
	}

	var bufferSize = 10240
	if config.Manager != "" {
		// No support for work-stealing, so workers shouldnot buffer tasks to prevent piling up in their own queues, which could cause imbalance among workers.
		bufferSize = 1
	}
	tasks := make(chan object.Object, bufferSize)
	wg := sync.WaitGroup{}
	concurrent = make(chan int, config.Threads)
	var pendingDone chan struct{}
	var progressDone chan struct{}
	var dbProgressDone chan struct{}
	var failureDone chan struct{}
	checkBalanceDone := initBandwidthLimiter(config)

	// nohup/管道等无 TTY 场景也走文本进度：否则进度条输出被静默丢弃，
	// 后台运行（nohup）时看不到任何进度信息。
	noProgressBar := config.Verbose || config.Quiet || config.Manager != "" || !isatty.IsTerminal(os.Stdout.Fd())
	progress := utils.NewProgress(noProgressBar)
	if noProgressBar {
		// 无进度条模式下，每 10 秒打印一次文本进度到 stderr
		progressDone = make(chan struct{})
		go func() {
			ticker := time.NewTicker(10 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					logger.Infof("Progress: scanned=%d copied=%d (%s) skipped=%d",
						handled.GetTotal(), copied.Current(), formatSize(copiedBytes.Current()), skipped.Current())
				case <-progressDone:
					return
				}
			}
		}()
	}
	handled = progress.AddCountBar("Scanned objects", 0)
	excluded = progress.AddCountSpinner("Excluded objects")
	excludedBytes = progress.AddByteSpinner("Excluded bytes")
	skipped = progress.AddCountSpinner("Skipped objects")
	skippedBytes = progress.AddByteSpinner("Skipped bytes")
	extra = progress.AddCountSpinner("Extra objects")
	extraBytes = progress.AddByteSpinner("Extra bytes")
	pending = progress.AddCountSpinner("Pending objects")
	copied = progress.AddCountSpinner("Copied objects")
	copiedBytes = progress.AddByteSpinner("Copied bytes")
	if config.CheckAll || config.CheckNew || config.CheckChange {
		checked = progress.AddCountSpinner("Checked objects")
		checkedBytes = progress.AddByteSpinner("Checked bytes")
	}
	if config.DeleteDst || config.DeleteSrcAfter {
		deleted = progress.AddCountSpinner("Deleted objects")
	}

	// 运行期间每 10 秒把实时计数（扫描/复制/跳过/失败）原位更新到 sync_jobs 汇总行，
	// 便于后台运行（nohup）时随时查库了解进度；只更新计数，不动 status/end_time。
	if syncDbService != nil {
		dbProgressDone = make(chan struct{})
		go func() {
			ticker := time.NewTicker(10 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					job := sync_db.JobInfo{
						ID:             syncDbJobID,
						TotalObjects:   handled.GetTotal(),
						CopiedObjects:  copied.Current(),
						SkippedObjects: skipped.Current(),
						TotalBytes:     copiedBytes.Current(),
					}
					if failed != nil {
						job.FailedObjects = failed.Current()
					}
					if deleted != nil {
						job.DeletedObjects = deleted.Current()
					}
					if err := syncDbService.UpdateJobProgress(syncDbJobID, job); err != nil {
						logger.Debugf("failed to update db job progress: %v", err)
					}
				case <-dbProgressDone:
					return
				}
			}
		}()
	}

	if checkpointMgr != nil {
		checkpointMgr.statsUpdater = func(stats *CheckpointStats) {
			stats.Copied = copied.Current()
			stats.CopiedBytes = copiedBytes.Current()
			if checked != nil {
				stats.Checked = checked.Current()
				stats.CheckedBytes = checkedBytes.Current()
			}
			if deleted != nil {
				stats.Deleted = deleted.Current()
			}
			stats.Skipped = skipped.Current()
			stats.SkippedBytes = skippedBytes.Current()
			stats.Handled = handled.Current()
			stats.Failed = 0
			checkpointMgr.checkpoint.RLock()
			for _, state := range checkpointMgr.checkpoint.PrefixState {
				state.RLock()
				stats.Failed += int64(len(state.FailedKeys))
				state.RUnlock()
			}
			checkpointMgr.checkpoint.RUnlock()
		}
	}

	// 只要持有需要持久化的状态（checkpoint / DB / gate / CSV）就安装信号处理器；
	// 不再只在 --enable-checkpoint 分支里安装。
	if checkpointMgr != nil || syncDbService != nil || gateBuf != nil || outputCSV != nil {
		defer installSignalHandler(checkpointMgr)()
	}

	// abortErr 记录"提前失败"的原因（producer / manager 出错）。非 nil 时收尾必须把 job
	// 记为 failed，并且不能删 checkpoint（下次可以续跑）。
	var abortErr error

	syncExitFunc := func() error {
		if config.Manager == "" {
			val := atomic.LoadInt64(&ignoreFiles)
			if val > 0 {
				logger.Infof("Ignored %d non-existent paths from the file list", val)
			}
			pending.SetCurrent(0)
			incrHandled(0)
			total := handled.GetTotal()
			progress.Done()
			if checkBalanceDone != nil {
				close(checkBalanceDone)
			}

			msg := fmt.Sprintf("Found: %d, excluded: %d (%s), skipped: %d (%s), copied: %d (%s), extra: %d (%s)", total,
				excluded.Current(), formatSize(excludedBytes.Current()),
				skipped.Current(), formatSize(skippedBytes.Current()),
				copied.Current(), formatSize(copiedBytes.Current()),
				extra.Current(), formatSize(extraBytes.Current()))
			if checked != nil {
				msg += fmt.Sprintf(", checked: %d (%s)", checked.Current(), formatSize(checkedBytes.Current()))
			}
			if deleted != nil {
				msg += fmt.Sprintf(", deleted: %d", deleted.Current())
			}
			if failed != nil {
				msg += fmt.Sprintf(", failed: %d", failed.Current())
			}
			if n := atomic.LoadInt64(&dstMissingCount); n > 0 {
				msg += fmt.Sprintf(", dst-missing: %d", n)
			}
			if n := atomic.LoadInt64(&gateSrcUpdatedCount); n > 0 {
				msg += fmt.Sprintf(", src-updated: %d", n)
			}
			if lost := total - handled.Current() - extra.Current(); lost > 0 {
				msg += fmt.Sprintf(", lost: %d", lost)
				var lostKeys []string
				scannedKeys.Range(func(k, _ interface{}) bool {
					if s, ok := k.(string); ok {
						lostKeys = append(lostKeys, s)
					}
					return true
				})
				sort.Strings(lostKeys)
				const lostKeyLimit = 100
				tracked := atomic.LoadInt64(&scannedKeysCount)
				note := ""
				if lost > tracked {
					note = fmt.Sprintf(", %d not tracked (cap %d)", lost-tracked, scannedKeysLimit)
				}
				if len(lostKeys) > lostKeyLimit {
					logger.Warnf("Lost objects (%d total, showing first %d tracked%s): %v", lost, lostKeyLimit, note, lostKeys[:lostKeyLimit])
				} else if len(lostKeys) > 0 {
					logger.Warnf("Lost objects (%d total, %d tracked%s): %v", lost, len(lostKeys), note, lostKeys)
				} else {
					logger.Warnf("Lost objects (%d total, none tracked%s)", lost, note)
				}
				// lost 对象始终落库（不受 --db-record-status 白名单限制），便于排查中止时未处理的对象；
				// 必须在 syncDbService.Close() 之前写入，保证异步队列能刷进库。
				if syncDbService != nil && len(lostKeys) > 0 {
					now := time.Now()
					recs := make([]sync_db.ObjectRecord, 0, len(lostKeys))
					for _, k := range lostKeys {
						recs = append(recs, sync_db.ObjectRecord{
							JobID:     syncDbJobID,
							SourceKey: k,
							TargetKey: k,
							Status:    sync_db.StatusLost,
							StartTime: now, // start_time/end_time 列不允许零值时间，直接写记录时刻
							EndTime:   now,
						})
					}
					if err := syncDbService.RecordObjects(recs); err != nil {
						logger.Warnf("Failed to record %d lost objects to db: %v", len(recs), err)
					}
				}
			}

			logger.Info(msg)
			// gate 记录说成功过、但目标端对象已不存在：这批对象没有被自动补复制，
			// 必须显式告警，否则只有明细表里一行 status='dst_missing' 能看出来。
			if n := atomic.LoadInt64(&dstMissingCount); n > 0 {
				logger.Warnf("%d object(s) were recorded as synced in the gate table but no longer exist on the destination; "+
					"they were NOT copied back (the deletion may be intentional). "+
					"Query the detail table for status='dst_missing' to review, and re-run with --force-update to restore them.", n)
				// 全部对象都被判为"目标端不存在"时，更可能是源/目标 key 空间不一致，
				// 而不是目标端真的被清空。典型原因：file:// 源 URL 少了尾斜杠——
				// 此时源端 key 带前导 "/"，与目标端 key 永远对不上，第一层门卫
				// 必然把每个对象都判为 dst-missing。不加这条提示会刷屏误导。
				if total > 0 && n >= total {
					logger.Warnf("ALL scanned objects were reported as dst-missing — this usually means the source and destination key spaces do not match " +
						"(e.g. a file:// source URL without a trailing slash yields keys with a leading '/'). " +
						"Verify that SRC and DST URLs both end with '/' (or neither), then re-run.")
				}
			}
			// 第二层门卫跳过、且目标端大小与源不一致：这批对象源目内容已经分叉
			// （目标端被外部改写）。跳过是设计意图，但必须让用户看得见——以前只有
			// gate 表的 diff 列有记录，nohup 后台跑完只看到 skipped: N，完全看不出来。
			if n := atomic.LoadInt64(&gateDiffSkipCount); n > 0 {
				gateDiffSkipMu.Lock()
				samples := append([]string(nil), gateDiffSkipSamples...)
				gateDiffSkipMu.Unlock()
				logger.Warnf("%d object(s) were skipped by the second-layer gate with a destination size that differs from the source "+
					"(the destination was modified after the last sync and is protected by the gate). "+
					"Query the gate table for diff=1 to review them, or re-run with --force-update to overwrite the destination with the source.", n)
				if len(samples) > 0 {
					logger.Warnf("First %d of them (key, src/dst size): %v", len(samples), samples)
				}
			}
			// 第一层门卫发现"源端 mtime 未变但 size 变了"：源端内容被保留 mtime 的方式
			// 覆盖过，目标端仍是旧副本，且**没有**被覆盖（判错就是静默毁数据）。
			// 必须让用户看得见：以前这条路径直接 GateSkip，连目标端 Head 都不发。
			if n := atomic.LoadInt64(&gateSrcUpdatedCount); n > 0 {
				gateSrcUpdatedMu.Lock()
				samples := append([]string(nil), gateSrcUpdatedSamples...)
				gateSrcUpdatedMu.Unlock()
				logger.Warnf("%d object(s) changed on the source WITHOUT an mtime change (the source was overwritten by something that "+
					"preserves mtime, e.g. cp -p / rsync -t / touch -r). They were NOT copied — overwriting the destination could destroy "+
					"data written there by the application. "+
					"Query the gate table for status='src_updated' to review them, then re-sync those keys with "+
					"--files-from <list> --force-update once you have confirmed the destination copy is stale.", n)
				if len(samples) > 0 {
					logger.Warnf("First %d of them (key, src size then -> now): %v", len(samples), samples)
				}
			}
			// 第一层快速路径跳过的对象数：mtime+size 双一致时 listing 层面没有任何信号
			// 能区分内容变没变（同长度原地改写查不出来）。这个数字以前完全不可见，
			// 打出来是为了让用户知道快速路径跳过了多少、其中有多少未经验证。
			if n := atomic.LoadInt64(&gateFastSkipCount); n > 0 {
				logger.Infof("%d object(s) were skipped by the first-layer gate (source mtime and size both unchanged since the last "+
					"successful sync). Their content consistency was NOT verified in this run: an in-place rewrite that keeps both "+
					"mtime and size is invisible at listing level. Use --check-all if you need content verification.", n)
			}
			// End db job (Close first to flush all records, then update stats)
			var dbCloseErr error
			var dbEndErr error
			if syncDbService != nil {
				dbCloseErr = syncDbService.Close()
				if dbCloseErr != nil {
					logger.Errorf("DB audit records were dropped: %v", dbCloseErr)
				}
				jobStatus := sync_db.JobCompleted
				if abortErr != nil || (failed != nil && failed.Current() > 0) || total > handled.Current()+extra.Current() ||
					atomic.LoadInt64(&dstMissingCount) > 0 || atomic.LoadInt64(&gateSrcUpdatedCount) > 0 || dbCloseErr != nil {
					// 存在失败对象、lost 对象（已扫描但未被处理），或 dst_missing 对象
					// （gate 记录说同步过、但目标端已不存在且未自动补复制），或 src_updated 对象
					// （源端内容变了但没同步）时，job 标记为 failed，避免把未完成的迁移误判为成功。
					// dst_missing 之前只让 job 记 completed、退出码 0，
					// nohup + cron 按退出码判断的流水线完全感知不到。
					jobStatus = sync_db.JobFailed
				}
				dbEndErr = syncDbService.EndJob(syncDbJobID, sync_db.JobInfo{
					ID:             syncDbJobID,
					Status:         jobStatus,
					EndTime:        time.Now(),
					TotalObjects:   handled.GetTotal(),
					CopiedObjects:  copied.Current(),
					SkippedObjects: skipped.Current(),
					FailedObjects: func() int64 {
						if failed != nil {
							return failed.Current()
						}
						return 0
					}(),
					DeletedObjects: func() int64 {
						if deleted != nil {
							return deleted.Current()
						}
						return 0
					}(),
					TotalBytes: copiedBytes.Current(),
				})
			}

			if failed != nil {
				if n := failed.Current(); n > 0 || total > handled.Current()+extra.Current() {
					if checkpointMgr != nil {
						if e := checkpointMgr.Save(checkpointMgr.checkpoint); e != nil {
							logger.Warnf("Failed to save checkpoint after failure: %v", e)
						}
					}
					return fmt.Errorf("failed to handle %d objects", n+total-handled.Current()-extra.Current())
				}
			}
			// dst_missing 同样要非零退出：目标端被外部删掉的对象没有被补复制，
			// 迁移并没有真正完成。收尾告警只在有人读日志时才可见，
			// 退出码是 nohup/编排系统唯一可靠的信号。
			// 不自动补复制的设计不变（删除可能是业务主动的），仍需用户用 --force-update 决定。
			if n := atomic.LoadInt64(&dstMissingCount); n > 0 {
				if checkpointMgr != nil {
					if e := checkpointMgr.Save(checkpointMgr.checkpoint); e != nil {
						logger.Warnf("Failed to save checkpoint after dst-missing: %v", e)
					}
				}
				return fmt.Errorf("%d object(s) recorded as synced in the gate table no longer exist on the destination "+
					"and were NOT copied back; re-run with --force-update to restore them", n)
			}
			// src_updated 同样要非零退出：源端内容已经变了但目标端还是旧副本，
			// 迁移并没有真正完成。收尾告警只在有人读日志时才可见，
			// 退出码是 nohup/编排系统唯一可靠的信号。
			// 不自动覆盖的设计不变（目标端可能已被应用改写），仍需用户确认后
			// 用 --files-from + --force-update 补。
			if n := atomic.LoadInt64(&gateSrcUpdatedCount); n > 0 {
				if checkpointMgr != nil {
					if e := checkpointMgr.Save(checkpointMgr.checkpoint); e != nil {
						logger.Warnf("Failed to save checkpoint after src-updated: %v", e)
					}
				}
				return fmt.Errorf("%d object(s) changed on the source without an mtime change and were NOT copied "+
					"(the destination may hold newer application data); query the gate table for status='src_updated', "+
					"then re-sync those keys with --files-from <list> --force-update", n)
			}
			if dbCloseErr != nil || dbEndErr != nil {
				if checkpointMgr != nil {
					if e := checkpointMgr.Save(checkpointMgr.checkpoint); e != nil {
						logger.Warnf("Failed to save checkpoint after DB audit failure: %v", e)
					}
				}
				if dbCloseErr != nil {
					return fmt.Errorf("DB audit records were not fully written: %w", dbCloseErr)
				}
				return fmt.Errorf("end db job: %w", dbEndErr)
			}
			if checkpointMgr != nil && abortErr == nil {
				if e := checkpointMgr.DeleteCheckpoint(); e != nil && !errors.Is(e, os.ErrNotExist) {
					logger.Warnf("Failed to delete checkpoint after completion: %v", e)
				}
			}
		} else {
			sendStats(config.Manager, workerUploads)
			for len(srcDelayDel) > 0 {
				sendStats(config.Manager, workerUploads)
			}
			logger.Infof("This worker process has already completed its tasks")
			// worker 进程同样会创建 job 行（StartJob 无条件执行），退出前必须
			// flush async 队列并标记 job 结束，否则 jobs 表会永久残留 running 记录，
			// 且最后一批（最多 batchSize 条）对象明细会丢失。
			if syncDbService != nil {
				dbCloseErr := syncDbService.Close()
				workerJobStatus := sync_db.JobCompleted
				if dbCloseErr != nil || (failed != nil && failed.Current() > 0) {
					workerJobStatus = sync_db.JobFailed
				}
				dbEndErr := syncDbService.EndJob(syncDbJobID, sync_db.JobInfo{
					ID:            syncDbJobID,
					Status:        workerJobStatus,
					EndTime:       time.Now(),
					TotalObjects:  handled.GetTotal(),
					CopiedObjects: copied.Current(),
					SkippedObjects: func() int64 {
						if skipped != nil {
							return skipped.Current()
						}
						return 0
					}(),
					FailedObjects: func() int64 {
						if failed != nil {
							return failed.Current()
						}
						return 0
					}(),
					TotalBytes: copiedBytes.Current(),
				})
				if dbCloseErr != nil {
					return fmt.Errorf("worker DB audit records were not fully written: %w", dbCloseErr)
				}
				if dbEndErr != nil {
					return fmt.Errorf("worker end db job: %w", dbEndErr)
				}
			}
		}
		return nil
	}

	// abortSync 在 producer / manager 提前失败时收尾。
	// 直接 return 会跳过 syncExitFunc()：StartJob 建的那行 job 会永远停在 running，
	// 异步明细队列里已写的记录也不会 flush，lost 对象也不会落库。
	// startProducer/startSingleProducer 返回错误前已排空 listing 流并等齐子 prefix
	// goroutine；produceFromList / restoreFromCheckpoint 也会等齐各自 goroutine。
	// 因此此时没有发送方还在向 tasks 写入：关闭 tasks 让 worker 正常退出，并等
	// worker 完成后才做 DB/checkpoint 收尾，避免收尾与 worker 并发、也避免 goroutine 泄漏。
	abortSync := func(cause error) error {
		abortErr = cause
		logger.Errorf("Aborting sync: %v", cause)
		// 先停掉定时进度/失败 watcher 与 checkpoint 周期保存，再做收尾；否则
		// abort 路径不经过正常末尾的 close 流程，这些 goroutine 会继续读取全局
		// 进度条并与后续收尾/下一次运行竞争。
		if pendingDone != nil {
			close(pendingDone)
		}
		if progressDone != nil {
			close(progressDone)
		}
		if dbProgressDone != nil {
			close(dbProgressDone)
		}
		if failureDone != nil {
			close(failureDone)
		}
		if checkpointMgr != nil {
			checkpointMgr.Stop()
		}
		close(tasks)
		wg.Wait()
		if exitErr := syncExitFunc(); exitErr != nil {
			logger.Warnf("Failed to finalize the aborted run: %v", exitErr)
		}
		return cause
	}

	if !config.Dry {
		failed = progress.AddCountSpinner("Failed objects")
		if config.MaxFailure > 0 {
			failureDone = make(chan struct{})
			go func() {
				ticker := time.NewTicker(time.Millisecond * 100)
				defer ticker.Stop()
				for {
					select {
					case <-ticker.C:
						if failed.Current() >= config.MaxFailure {
							logger.Infof("the maximum error limit of %d was reached, stop now", config.MaxFailure)
							_ = syncExitFunc()
							// os.Exit 不跑 defer：Sync() 里 flush gate buffer 的那个 defer 不会执行，
							// 最后 ≤500 条 gate 记录会静默丢失，收尾的
							// "Gate records: N saved, M dropped" 也一条都不会打。
							// 这里显式刷一次，与正常收尾的语义对齐。
							if gateBuf != nil {
								if err := gateBuf.Close(); err != nil {
									logger.Warnf("Failed to flush gate records: %v", err)
								}
								saved, dropped := gateBuf.Stats()
								logger.Infof("Gate records: %d saved, %d dropped", saved, dropped)
								if dropped > 0 {
									logger.Warnf("Two-layer gate dropped %d record(s) because the DB write failed — those objects keep no gate record, so the next run re-checks them against the destination.", dropped)
								}
							}
							os.Exit(1)
						}
					case <-failureDone:
						return
					}
				}
			}()
		}
	}

	if config.Manager == "" && config.FilesFrom != "" {
		listedPrefix = progress.AddCountSpinner("Prefix")
	}

	pendingDone = make(chan struct{})
	go func() {
		ticker := time.NewTicker(time.Millisecond * 100)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				pending.SetCurrent(int64(len(tasks)))
			case <-pendingDone:
				return
			}
		}
	}()

	initSyncMetrics(config)
	for i := 0; i < config.Threads; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			worker(tasks, src, dst, config, checkpointMgr, uploads)
		}()
	}

	if len(config.Exclude) > 0 {
		config.rules = parseIncludeRules(os.Args)
	}

	if config.Manager == "" {
		if len(config.Workers) > 0 {
			addr, err := startManager(config, tasks, checkpointMgr)
			if err != nil {
				return abortSync(err)
			}
			launchWorker(addr, config, &wg)
		}
		logger.Infof("Syncing from %q to %q", maskStorageURL(src), maskStorageURL(dst))
		if config.Start != "" {
			logger.Infof("first key: %q", config.Start)
		}
		if config.End != "" {
			logger.Infof("last key: %q", config.End)
		}
		config.concurrentList = make(chan int, config.ListThreads)
		if checkpoint != nil && len(unresolvedKeys) > 0 {
			recheckUnresolvedObjects(tasks, src, dst, unresolvedKeys, config, checkpointMgr)
		}

		var err error
		if config.FilesFrom != "" {
			err = produceFromList(tasks, src, dst, config, checkpointMgr)
		} else if checkpoint != nil {
			err = restoreFromCheckpoint(tasks, src, dst, config, checkpointMgr)
		} else {
			err = startProducer(tasks, src, dst, "", config.ListDepth, config, checkpointMgr)
		}
		if err != nil {
			return abortSync(err)
		}
		close(tasks)
	} else {
		go fetchJobs(tasks, config, uploads)
		statsDone := make(chan struct{})
		defer close(statsDone)
		go func() {
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					sendStats(config.Manager, workerUploads)
				case <-statsDone:
					return
				}
			}
		}()
	}
	wg.Wait()

	if pendingDone != nil {
		close(pendingDone)
	}
	if progressDone != nil {
		close(progressDone)
	}
	if dbProgressDone != nil {
		close(dbProgressDone)
	}
	if failureDone != nil {
		close(failureDone)
	}

	if checkpointMgr != nil {
		checkpointMgr.Stop()
	}

	if config.Manager == "" {
		delayDelFunc := func(storage object.ObjectStorage, keys []string) {
			if len(keys) > 0 {
				logger.Infof("delete %d dirs from %s", len(keys), storage)
				sort.Strings(keys)
			}
			for i := len(keys) - 1; i >= 0; i-- {
				incrHandled(1)
				_ = deleteObj(storage, keys[i], config.Dry)
			}
		}
		delWg := sync.WaitGroup{}

		delWg.Add(1)
		go func() {
			delayDelFunc(src, srcDelayDel)
			delWg.Done()
		}()
		delWg.Add(1)
		go func() {
			if checkpointMgr != nil && config.DeleteDst {
				delayDelFunc(checkpointMgr.dst, []string{checkpointMgr.checkpointKey})
			}
			delayDelFunc(dst, dstDelayDel)
			delWg.Done()
		}()
		delWg.Wait()
	}
	return syncExitFunc()
}

// srcMetaOf builds the metadata to write for a headed source object, applying
// --transform-meta.
func srcMetaOf(srcObj object.Object) object.ObjectMeta {
	metadata := srcObj.Metadata()
	if transformMeta {
		metadata = transformMetadata(metadata, srcObj.Mtime())
	}
	return object.ObjectMeta{
		ContentType: srcObj.ContentType(),
		Metadata:    metadata,
	}
}

// headWithRetry heads key on the given storage for the Head-driven modes
// (flatten, and the main copy path's getSrcMeta), which lean on Head for
// every decision
// while Head is the only operation without any retry: the s3 SDK retryer is
// disabled (RetryMaxAttempts=1) and the data path retries via try(3) instead.
// A not-found result is definitive and short-circuits without retrying, so the
// common first-run path (most objects 404) pays no retry overhead; other
// errors (throttling, timeouts) are retried via try and, once exhausted,
// returned instead of being guessed as "not exists" -- treating them as
// not-exists would make --ignore-existing overwrite existing objects.
func headWithRetry(store object.ObjectStorage, key string) (obj object.Object, notExists bool, err error) {
	err = try(3, func() error {
		o, e := store.Head(ctx, key)
		if os.IsNotExist(e) {
			notExists = true
			return nil
		}
		if e == nil {
			obj = o
		}
		return e
	})
	return
}

// recordModeObject 直接调用 RecordObject 写独立模式（flatten）与 gate 跳过明细，
// 不经过 dbRecordStatusSet 白名单（与 scanOnly/scanSingle 一致，见
// parseDbRecordStatus 注释），保证 --db 下全部结果落库。
func recordModeObject(sourceKey, targetKey string, size int64, startTime time.Time, status sync_db.ObjectStatus, errMsg string) {
	if syncDbService == nil {
		return
	}
	_ = syncDbService.RecordObject(sync_db.ObjectRecord{
		JobID:     syncDbJobID,
		SourceKey: sourceKey,
		TargetKey: targetKey,
		Size:      size,
		Status:    status,
		ErrorMsg:  errMsg,
		StartTime: startTime,
		EndTime:   time.Now(),
	})
}

// claimLimit atomically claims one slot of --limit, mirroring the produce-side
// CAS loop in the normal pipeline. A negative limit means unlimited.
func claimLimit(config *Config) bool {
	if atomic.LoadInt64(&config.Limit) < 0 {
		return true
	}
	for {
		cur := atomic.LoadInt64(&config.Limit)
		if cur <= 0 {
			return false
		}
		if atomic.CompareAndSwapInt64(&config.Limit, cur, cur-1) {
			return true
		}
	}
}

// flattenSrcView presents a source ObjectStorage whose objects are addressed
// by basename: Get/Head translate a flat key back to the original source key
// recorded during listing, so copyData can copy original->flat with one key.
type flattenSrcView struct {
	object.ObjectStorage
	orig *sync.Map // flat key -> original source key
}

func (v *flattenSrcView) Get(ctx context.Context, key string, off, limit int64, getters ...object.AttrGetter) (io.ReadCloser, error) {
	if o, ok := v.orig.Load(key); ok {
		key = o.(string)
	}
	return v.ObjectStorage.Get(ctx, key, off, limit, getters...)
}

func (v *flattenSrcView) Head(ctx context.Context, key string) (object.Object, error) {
	if o, ok := v.orig.Load(key); ok {
		key = o.(string)
	}
	return v.ObjectStorage.Head(ctx, key)
}

// flattenOnly copies src into dst with every object placed at the destination
// root under its basename. Decisions are Head-driven instead of the listing
// merge join (source keys and flattened destination keys live in different key
// spaces and cannot be merged), keeping the usual meanings of
// --ignore-existing / -u / --force-update / default size comparison.
// Different source keys sharing one basename are reported as failed.
func flattenOnly(src, dst object.ObjectStorage, config *Config) (retErr error) {
	var copied, skipped, errCount, handled int64
	// listFailed tracks the nil sentinel that listAll sends when listing fails
	// mid-way (pagination error after retries, or out-of-order keys); declared
	// here so the EndJob defer below can see the final state.
	var listFailed atomic.Bool
	// aborted is set once --max-failure is reached; workers then drain the
	// listing without processing so the listing goroutine is not left blocked.
	var aborted atomic.Bool
	startTime := time.Now()
	defer func() {
		if syncDbService != nil {
			closeErr := syncDbService.Close()
			jobStatus := sync_db.JobCompleted
			if retErr != nil || errCount > 0 || listFailed.Load() || closeErr != nil {
				jobStatus = sync_db.JobFailed
			}
			if err := syncDbService.EndJob(syncDbJobID, sync_db.JobInfo{
				ID:             syncDbJobID,
				Status:         jobStatus,
				EndTime:        time.Now(),
				TotalObjects:   handled,
				CopiedObjects:  copied,
				SkippedObjects: skipped,
				FailedObjects:  errCount,
			}); err != nil && retErr == nil {
				retErr = fmt.Errorf("flatten: end db job: %w", err)
			}
			if closeErr != nil && retErr == nil {
				retErr = fmt.Errorf("flatten: failed to flush DB audit records: %w", closeErr)
			}
		}
	}()

	srcObjects, err := listAll(ctx, src, "", "", "", true, true)
	if err != nil {
		return err
	}
	rules := modeRules(config)
	view := &flattenSrcView{ObjectStorage: src, orig: &sync.Map{}}
	flattenOne := func(obj object.Object) (sync_db.ObjectStatus, string) {
		orig := obj.Key()
		flat := path.Base(orig)
		if prev, loaded := view.orig.LoadOrStore(flat, orig); loaded && prev.(string) != orig {
			return sync_db.StatusFailed, fmt.Sprintf("flatten conflict: %q and %q share the same basename %q", orig, prev, flat)
		}
		dstObj, notExists, headErr := headWithRetry(dst, flat)
		if headErr != nil {
			return sync_db.StatusFailed, fmt.Sprintf("head dst %s: %s", flat, headErr)
		}
		if notExists {
			if config.Existing {
				return sync_db.StatusSkipped, "not on destination (--existing)"
			}
		} else {
			if config.IgnoreExisting {
				return sync_db.StatusSkipped, ""
			}
			needCopy := config.ForceUpdate ||
				(config.Update && obj.Mtime().Unix() > dstObj.Mtime().Unix()) ||
				(!config.Update && obj.Size() != dstObj.Size())
			if !needCopy {
				return sync_db.StatusSkipped, ""
			}
		}
		if config.Dry {
			logger.Infof("Dry-run: copy %s -> %s", orig, flat)
			return sync_db.StatusCopied, ""
		}
		if _, err := copyData(view, dst, flat, obj.Size(), obj.Mtime(), false, nil); err != nil {
			return sync_db.StatusFailed, err.Error()
		}
		if config.CheckChange {
			// checkChange 需要同时检查源对象在传输期间没变、以及目标端大小正确；
			// flatten 的源 key 是原始路径（view 内部映射），目标 key 是扁平 basename。
			if err := checkChange(view, dst, obj, flat, config); err != nil {
				return sync_db.StatusFailed, err.Error()
			}
		}
		if mc, ok := dst.(object.MtimeChanger); ok {
			if err := mc.Chtimes(flat, obj.Mtime()); err != nil && !errors.Is(err, utils.ErrNotSUP) {
				logger.Warnf("Update mtime of %s: %s", flat, err)
			}
		}
		return sync_db.StatusCopied, ""
	}
	threads := config.Threads
	if threads <= 0 {
		threads = 10
	}
	// copyData relies on these globals (doCopySingle0's concurrency slot,
	// withProgress' copiedBytes), which the normal pipeline initializes after
	// the flatten branch has already returned; do it here like InitForCopyData.
	concurrent = make(chan int, threads)
	progress := utils.NewProgress(true)
	copiedBytes = progress.AddByteSpinner("Copied bytes")
	if config.CheckAll || config.CheckNew || config.CheckChange {
		checked = progress.AddCountSpinner("Checked objects")
		checkedBytes = progress.AddByteSpinner("Checked bytes")
	}
	defer progress.Done()
	// Honor --bwlimit / --traffic-control-url like the normal pipeline does;
	// stop the traffic-control poller goroutine on return.
	if checkBalanceDone := initBandwidthLimiter(config); checkBalanceDone != nil {
		defer close(checkBalanceDone)
	}
	var wg sync.WaitGroup
	for i := 0; i < threads; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for obj := range srcObjects {
				if obj == nil {
					listFailed.Store(true)
					continue
				}
				if aborted.Load() {
					continue
				}
				if !config.Dirs && obj.IsDir() {
					continue
				}
				if !filterKey(obj, startTime, rules, config) {
					continue
				}
				if !claimLimit(config) {
					continue
				}
				objStart := time.Now()
				status, errMsg := flattenOne(obj)
				switch status {
				case sync_db.StatusCopied:
					atomic.AddInt64(&copied, 1)
				case sync_db.StatusSkipped:
					atomic.AddInt64(&skipped, 1)
				default:
					atomic.AddInt64(&errCount, 1)
					logger.Errorf("Flatten %s: %s", obj.Key(), errMsg)
				}
				recordModeObject(obj.Key(), path.Base(obj.Key()), obj.Size(), objStart, status, errMsg)
				if status == sync_db.StatusFailed && config.MaxFailure > 0 && atomic.LoadInt64(&errCount) >= config.MaxFailure {
					aborted.Store(true)
				}
				if n := atomic.AddInt64(&handled, 1); n%1000 == 0 {
					logger.Infof("Flatten progress: %d handled, %d copied, %d skipped, %d errors in %s",
						n, atomic.LoadInt64(&copied), atomic.LoadInt64(&skipped), atomic.LoadInt64(&errCount), time.Since(startTime))
				}
			}
		}()
	}
	wg.Wait()
	duration := time.Since(startTime)
	logger.Infof("Flatten complete: handled %d, copied %d, skipped %d, errors %d in %s (%.1f obj/s)",
		handled, copied, skipped, errCount, duration, float64(handled)/duration.Seconds())
	if aborted.Load() {
		return fmt.Errorf("flatten: aborted after %d failures (--max-failure=%d), %d objects handled",
			atomic.LoadInt64(&errCount), config.MaxFailure, atomic.LoadInt64(&handled))
	}
	if errCount > 0 {
		return fmt.Errorf("failed to handle %d objects", errCount)
	}
	if listFailed.Load() {
		return fmt.Errorf("listing source failed, only %d objects were handled", atomic.LoadInt64(&handled))
	}
	return nil
}

func initSyncMetrics(config *Config) {
	if config.Registerer != nil {
		config.Registerer.MustRegister(
			prometheus.NewCounterFunc(prometheus.CounterOpts{
				Name: "scanned",
				Help: "Scanned objects",
			}, func() float64 {
				return float64(handled.Total())
			}),
			prometheus.NewCounterFunc(prometheus.CounterOpts{
				Name: "excluded",
				Help: "Excluded objects",
			}, func() float64 {
				return float64(excluded.Current())
			}),
			prometheus.NewCounterFunc(prometheus.CounterOpts{
				Name: "excluded_bytes",
				Help: "Excluded bytes",
			}, func() float64 {
				return float64(excludedBytes.Current())
			}),
			prometheus.NewCounterFunc(prometheus.CounterOpts{
				Name: "extra",
				Help: "Extra objects",
			}, func() float64 {
				return float64(extra.Current())
			}),
			prometheus.NewCounterFunc(prometheus.CounterOpts{
				Name: "extra_bytes",
				Help: "Extra bytes",
			}, func() float64 {
				return float64(extraBytes.Current())
			}),
			prometheus.NewCounterFunc(prometheus.CounterOpts{
				Name: "handled",
				Help: "Handled objects",
			}, func() float64 {
				return float64(handled.Current())
			}),
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name: "pending",
				Help: "Pending objects",
			}, func() float64 {
				return float64(pending.Current())
			}),
			prometheus.NewCounterFunc(prometheus.CounterOpts{
				Name: "copied",
				Help: "Copied objects",
			}, func() float64 {
				return float64(copied.Current())
			}),
			prometheus.NewCounterFunc(prometheus.CounterOpts{
				Name: "copied_bytes",
				Help: "Copied bytes",
			}, func() float64 {
				return float64(copiedBytes.Current())
			}),
			prometheus.NewCounterFunc(prometheus.CounterOpts{
				Name: "skipped",
				Help: "Skipped objects",
			}, func() float64 {
				return float64(skipped.Current())
			}),
			prometheus.NewCounterFunc(prometheus.CounterOpts{
				Name: "skipped_bytes",
				Help: "Skipped bytes",
			}, func() float64 {
				return float64(skippedBytes.Current())
			}),
		)
		if failed != nil {
			config.Registerer.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
				Name: "failed",
				Help: "Failed objects",
			}, func() float64 {
				return float64(failed.Current())
			}))
		}
		if deleted != nil {
			config.Registerer.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
				Name: "deleted",
				Help: "Deleted objects",
			}, func() float64 {
				return float64(deleted.Current())
			}))
		}
		if checked != nil && checkedBytes != nil {
			config.Registerer.MustRegister(
				prometheus.NewCounterFunc(prometheus.CounterOpts{
					Name: "checked",
					Help: "Checked objects",
				}, func() float64 {
					return float64(checked.Current())
				}),
				prometheus.NewCounterFunc(prometheus.CounterOpts{
					Name: "checked_bytes",
					Help: "Checked bytes",
				}, func() float64 {
					return float64(checkedBytes.Current())
				}))
		}
		if listedPrefix != nil {
			config.Registerer.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
				Name: "Prefix",
				Help: "listed prefix",
			}, func() float64 {
				return float64(listedPrefix.Current())
			}))
		}
	}
}
