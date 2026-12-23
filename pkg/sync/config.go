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
	"math"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/cast"
	"github.com/urfave/cli/v2"
)

type Config struct {
	StorageClass      string
	Start             string
	End               string
	Threads           int
	Update            bool
	ForceUpdate       bool
	MaxFailure        int64
	Dry               bool
	DeleteSrcAfter    bool
	DeleteDst         bool
	MatchFullPath     bool
	Dirs              bool
	Exclude           []string
	Include           []string
	Existing          bool
	IgnoreExisting    bool
	Links             bool
	Inplace           bool
	Limit             int64
	Manager           string
	Workers           []string
	ManagerAddr       string
	ListThreads       int
	ListDepth         int
	BWLimit           int64
	TrafficControlURL string
	NoHTTPS           bool
	Verbose           bool
	Quiet             bool
	CheckAll          bool
	CheckNew          bool
	CheckChange       bool
	MaxSize           int64
	MinSize           int64
	MaxAge            time.Duration
	MinAge            time.Duration
	StartTime         time.Time
	EndTime           time.Time
	Env               map[string]string `json:"-"`

	FilesFrom       string
	FilesFromDigest string // MD5 of FilesFrom content; filled by NewCheckpointManager
	Style           string

	EnableCheckpoint     bool
	CheckpointInterval   time.Duration
	CheckpointForceReset bool
	CheckpointFile       string
	PreserveMeta         bool
	TransformMeta        bool
	DbDSN                string
	GateMode             string // --gate: auto（默认）/ on / off
	Scan                 bool
	ScanSingle           bool
	OutputFile           string
	FullKey              bool
	DbRecordStatus       []string
	Flatten              bool

	rules          []rule
	concurrentList chan int              `json:"-"`
	Registerer     prometheus.Registerer `json:"-"`
}

// LimitDecr atomically decrements the Limit counter.
func (c *Config) LimitDecr() {
	atomic.AddInt64(&c.Limit, -1)
}

const JFS_UMASK = "JFS_UMASK"

func envList() []string {
	return []string{
		"ACCESS_KEY",
		"SECRET_KEY",
		"SESSION_TOKEN",

		"MINIO_ACCESS_KEY",
		"MINIO_SECRET_KEY",
		"MINIO_REGION",

		"META_PASSWORD",
		"REDIS_PASSWORD",
		"SENTINEL_PASSWORD",
		"SENTINEL_PASSWORD_FOR_OBJ",

		"AZURE_STORAGE_CONNECTION_STRING",

		"BDCLOUD_DEFAULT_REGION",
		"BDCLOUD_ACCESS_KEY",
		"BDCLOUD_SECRET_KEY",

		"COS_SECRETID",
		"COS_SECRETKEY",

		"EOS_ACCESS_KEY",
		"EOS_SECRET_KEY",
		"EOS_TOKEN",

		"GOOGLE_CLOUD_PROJECT",

		"HADOOP_USER_NAME",
		"HADOOP_SUPER_USER",
		"HADOOP_SUPER_GROUP",
		"HADOOP_CONF_DIR",
		"HADOOP_HOME",
		"KRB5_CONFIG",
		"KRB5CCNAME",
		"KRB5KEYTAB",
		"KRB5KEYTAB_BASE64",
		"KRB5PRINCIPAL",

		"AWS_REGION",
		"AWS_DEFAULT_REGION",

		"HWCLOUD_DEFAULT_REGION",
		"HWCLOUD_ACCESS_KEY",
		"HWCLOUD_SECRET_KEY",

		"ALICLOUD_REGION_ID",
		"ALICLOUD_ACCESS_KEY_ID",
		"ALICLOUD_ACCESS_KEY_SECRET",
		"SECURITY_TOKEN",

		"CEPH_ADMIN_SOCKET",
		"CEPH_LOG_FILE",

		"QINIU_DOMAIN",

		"SCW_ACCESS_KEY",
		"SCW_SECRET_KEY",

		"SSH_PRIVATE_KEY_PATH",
		"SSH_AUTH_SOCK",

		"JFS_RSA_PASSPHRASE",
		"PYROSCOPE_AUTH_TOKEN",
		"DISPLAY_PROGRESSBAR",
		"CGOFUSE_TRACE",
		"JUICEFS_DEBUG",
		"JUICEFS_LOGLEVEL",
	}
}

func NewConfigFromCli(c *cli.Context) *Config {
	if c.Int64("limit") < -1 {
		logger.Fatal("limit should not be less than -1")
	}
	var startTime, endTime time.Time
	var err error
	if c.IsSet("start-time") {
		startTime, err = cast.ToTimeInDefaultLocationE(c.String("start-time"), time.Local)
		if err != nil {
			logger.Fatalf("failed to parse start time %q: %v", c.String("start-time"), err)
		}
	}
	if c.IsSet("end-time") {
		endTime, err = cast.ToTimeInDefaultLocationE(c.String("end-time"), time.Local)
		if err != nil {
			logger.Fatalf("failed to parse end time %q: %v", c.String("end-time"), err)
		}
	}
	cfg := &Config{
		StorageClass:         c.String("storage-class"),
		Start:                c.String("start"),
		End:                  c.String("end"),
		Threads:              c.Int("threads"),
		ListThreads:          c.Int("list-threads"),
		ListDepth:            c.Int("list-depth"),
		Update:               c.Bool("update"),
		ForceUpdate:          c.Bool("force-update"),
		Dirs:                 c.Bool("dirs"),
		Dry:                  c.Bool("dry"),
		MaxFailure:           c.Int64("max-failure"),
		DeleteSrcAfter:       c.Bool("delete-src-after"),
		DeleteDst:            c.Bool("delete-dst"),
		Exclude:              c.StringSlice("exclude"),
		Include:              c.StringSlice("include"),
		MatchFullPath:        c.Bool("match-full-path"),
		Existing:             c.Bool("existing"),
		IgnoreExisting:       c.Bool("ignore-existing"),
		Links:                c.Bool("links"),
		Inplace:              c.Bool("inplace"),
		Limit:                c.Int64("limit"),
		Workers:              c.StringSlice("worker"),
		ManagerAddr:          c.String("manager-addr"),
		Manager:              c.String("manager"),
		BWLimit:              utils.ParseMbps(c, "bwlimit"),
		TrafficControlURL:    c.String("traffic-control-url"),
		NoHTTPS:              c.Bool("no-https"),
		Verbose:              c.Bool("verbose"),
		Quiet:                c.Bool("quiet"),
		CheckAll:             c.Bool("check-all"),
		CheckNew:             c.Bool("check-new"),
		CheckChange:          c.Bool("check-change"),
		MaxSize:              int64(utils.ParseBytes(c, "max-size", 'B')),
		MinSize:              int64(utils.ParseBytes(c, "min-size", 'B')),
		MaxAge:               utils.Duration(c.String("max-age")),
		MinAge:               utils.Duration(c.String("min-age")),
		StartTime:            startTime,
		EndTime:              endTime,
		FilesFrom:            c.String("files-from"),
		Style:                c.String("style"),
		EnableCheckpoint:     c.Bool("enable-checkpoint"),
		CheckpointInterval:   c.Duration("checkpoint-interval"),
		CheckpointForceReset: c.Bool("checkpoint-force-reset"),
		CheckpointFile:       c.String("checkpoint-file"),
		PreserveMeta:         c.Bool("preserve-meta"),
		TransformMeta:        c.Bool("transform-meta"),
		DbDSN:                c.String("db"),
		GateMode:             c.String("gate"),
		Scan:                 c.Bool("scan"),
		ScanSingle:           c.Bool("scan-single"),
		OutputFile:           c.String("output"),
		FullKey:              c.Bool("full-key"),
		DbRecordStatus:       c.StringSlice("db-record-status"),
		Flatten:              c.Bool("flatten"),
		Env:                  make(map[string]string),
	}
	if !c.IsSet("max-size") {
		cfg.MaxSize = math.MaxInt64
	}
	if cfg.MinSize > cfg.MaxSize {
		logger.Fatal("min-size should not be larger than max-size")
	}
	if cfg.MaxAge > 0 && cfg.MinAge > cfg.MaxAge {
		logger.Fatal("min-age should not be larger than max-age")
	}
	if cfg.Threads <= 0 {
		logger.Warnf("threads should be larger than 0, reset it to 1")
		cfg.Threads = 1
	}
	if cfg.CheckpointFile != "" && !cfg.EnableCheckpoint {
		logger.Warnf("--checkpoint-file is set but --enable-checkpoint is off; checkpoint will not be used")
	}
	if cfg.TransformMeta && !cfg.PreserveMeta {
		logger.Fatal("--transform-meta requires --preserve-meta")
	}
	for _, key := range envList() {
		if os.Getenv(key) != "" {
			cfg.Env[key] = os.Getenv(key)
		}
	}
	// pass all the variable that contains "JFS"
	for _, ekv := range os.Environ() {
		key := strings.Split(ekv, "=")[0]
		if strings.Contains(key, "JFS") {
			cfg.Env[key] = os.Getenv(key)
		}
	}
	// pass umask to workers
	cfg.Env[JFS_UMASK] = strconv.Itoa(utils.GetUmask())

	// workers: set umask for the current process
	if umask := os.Getenv(JFS_UMASK); umask != "" {
		utils.SetUmask(cast.ToInt(umask))
	}

	return cfg
}

// SnapshotForCheckpoint returns a copy of the Config that is safe to marshal
// while producers concurrently mutate Limit with atomic operations. A struct
// copy would read Limit non-atomically (data race with LimitDecr/CAS), so
// Limit is loaded explicitly and every other field is copied by name.
func (c *Config) SnapshotForCheckpoint() *Config {
	if c == nil {
		return nil
	}
	n := &Config{}
	n.StorageClass = c.StorageClass
	n.Start = c.Start
	n.End = c.End
	n.Threads = c.Threads
	n.Update = c.Update
	n.ForceUpdate = c.ForceUpdate
	n.MaxFailure = c.MaxFailure
	n.Dry = c.Dry
	n.DeleteSrcAfter = c.DeleteSrcAfter
	n.DeleteDst = c.DeleteDst
	n.MatchFullPath = c.MatchFullPath
	n.Dirs = c.Dirs
	n.Exclude = c.Exclude
	n.Include = c.Include
	n.Existing = c.Existing
	n.IgnoreExisting = c.IgnoreExisting
	n.Links = c.Links
	n.Inplace = c.Inplace
	n.Limit = atomic.LoadInt64(&c.Limit)
	n.Manager = c.Manager
	n.Workers = c.Workers
	n.ManagerAddr = c.ManagerAddr
	n.ListThreads = c.ListThreads
	n.ListDepth = c.ListDepth
	n.BWLimit = c.BWLimit
	n.TrafficControlURL = c.TrafficControlURL
	n.NoHTTPS = c.NoHTTPS
	n.Verbose = c.Verbose
	n.Quiet = c.Quiet
	n.CheckAll = c.CheckAll
	n.CheckNew = c.CheckNew
	n.CheckChange = c.CheckChange
	n.MaxSize = c.MaxSize
	n.MinSize = c.MinSize
	n.MaxAge = c.MaxAge
	n.MinAge = c.MinAge
	n.StartTime = c.StartTime
	n.EndTime = c.EndTime
	n.Env = c.Env
	n.FilesFrom = c.FilesFrom
	n.FilesFromDigest = c.FilesFromDigest
	n.Style = c.Style
	n.EnableCheckpoint = c.EnableCheckpoint
	n.CheckpointInterval = c.CheckpointInterval
	n.CheckpointForceReset = c.CheckpointForceReset
	n.CheckpointFile = c.CheckpointFile
	n.PreserveMeta = c.PreserveMeta
	n.TransformMeta = c.TransformMeta
	n.DbDSN = c.DbDSN
	n.GateMode = c.GateMode
	n.Scan = c.Scan
	n.ScanSingle = c.ScanSingle
	n.OutputFile = c.OutputFile
	n.FullKey = c.FullKey
	n.DbRecordStatus = c.DbRecordStatus
	n.Flatten = c.Flatten
	return n
}
