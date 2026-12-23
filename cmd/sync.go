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

package cmd

import (
	"errors"
	"fmt"
	"net"
	_ "net/http/pprof"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/juicedata/juicefs/pkg/metric"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/sync"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/urfave/cli/v2"
)

func cmdSync() *cli.Command {
	return &cli.Command{
		Name:      "sync",
		Action:    doSync,
		Category:  "TOOL",
		Usage:     "Sync between two storages",
		ArgsUsage: "SRC DST",
		Description: `
This tool spawns multiple threads to concurrently syncs objects of two data storages.
SRC and DST should be [NAME://][ACCESS_KEY:SECRET_KEY[:TOKEN]@]BUCKET[.ENDPOINT][/PREFIX].

Include/exclude pattern rules:
The include/exclude rules each specify a pattern that is matched against the names of the files that are going to be transferred.  These patterns can take several forms:

- if the pattern ends with a / then it will only match a directory, not a file, link, or device.
- it chooses between doing a simple string match and wildcard matching by checking if the pattern contains one of these three wildcard characters: '*', '?', and '[' .
- a '*' matches any non-empty path component (it stops at slashes).
- a '?' matches any character except a slash (/).
- a '[' introduces a character class, such as [a-z] or [[:alpha:]].
- in a wildcard pattern, a backslash can be used to escape a wildcard character, but it is matched literally when no wildcards are present.
- it does a prefix match of pattern, i.e. always recursive

Examples:
# Sync object from OSS to S3
$ juicefs sync oss://mybucket.oss-cn-shanghai.aliyuncs.com s3://mybucket.s3.us-east-2.amazonaws.com

# Sync objects from S3 to a local directory
$ juicefs sync s3://mybucket.s3.us-east-2.amazonaws.com/ file:///mnt/data/ -p 50

# SRC: a1/b1,a2/b2,aaa/b1   DST: empty   sync result: aaa/b1
$ juicefs sync --exclude='a?/b*' s3://mybucket.s3.us-east-2.amazonaws.com/ /mnt/jfs/

# SRC: a1/b1,a2/b2,aaa/b1   DST: empty   sync result: a1/b1,aaa/b1
$ juicefs sync --include='a1/b1' --exclude='a[1-9]/b*' s3://mybucket.s3.us-east-2.amazonaws.com/ /mnt/jfs/

# SRC: a1/b1,a2/b2,aaa/b1,b1,b2  DST: empty   sync result: b2
$ juicefs sync --include='a1/b1' --exclude='a*' --include='b2' --exclude='b?' s3://mybucket.s3.us-east-2.amazonaws.com/ /mnt/jfs/

Details: https://juicefs.com/docs/community/administration/sync
Supported storage systems: https://juicefs.com/docs/community/how_to_setup_object_storage#supported-object-storage`,

		Flags: expandFlags(
			selectionFlags(),
			syncActionFlags(),
			syncStorageFlags(),
			clusterFlags(),
			addCategories("METRICS", []cli.Flag{
				&cli.StringFlag{
					Name:  "metrics",
					Value: "127.0.0.1:9567",
					Usage: "address to export metrics",
				},
				&cli.StringFlag{
					Name:  "consul",
					Value: "127.0.0.1:8500",
					Usage: "consul address to register",
				},
			}),
		),
	}
}

func selectionFlags() []cli.Flag {
	return addCategories("SELECTION", []cli.Flag{
		&cli.StringFlag{
			Name:    "start",
			Aliases: []string{"s"},
			Usage:   "the first `KEY` to sync",
		},
		&cli.StringFlag{
			Name:    "end",
			Aliases: []string{"e"},
			Usage:   "the last `KEY` to sync",
		},
		&cli.StringSliceFlag{
			Name:  "exclude",
			Usage: "exclude Key matching PATTERN",
		},
		&cli.StringSliceFlag{
			Name:  "include",
			Usage: "don't exclude Key matching PATTERN, need to be used with \"--exclude\" option",
		},
		&cli.BoolFlag{
			Name:  "match-full-path",
			Usage: "match filters again the full path",
		},
		&cli.StringFlag{
			Name:  "max-size",
			Usage: "skip files larger than `SIZE`",
		},
		&cli.StringFlag{
			Name:  "min-size",
			Usage: "skip files smaller than `SIZE`",
		},
		&cli.StringFlag{
			Name:  "max-age",
			Usage: "skip files older than `DURATION`",
		},
		&cli.StringFlag{
			Name:  "min-age",
			Usage: "skip files newer than `DURATION`",
		},
		&cli.StringFlag{
			Name:  "start-time",
			Usage: "skip files modified before start-time. example: 2006-01-02 15:04:05",
		},
		&cli.StringFlag{
			Name:  "end-time",
			Usage: "skip files modified after end-time. example: 2006-01-02 15:04:05",
		},
		&cli.Int64Flag{
			Name:  "limit",
			Usage: "limit the number of objects that will be processed (-1 is unlimited, 0 is to process nothing)",
			Value: -1,
		},
		&cli.BoolFlag{
			Name:    "update",
			Aliases: []string{"u"},
			Usage:   "skip files if the destination is newer",
		},
		&cli.BoolFlag{
			Name:    "force-update",
			Aliases: []string{"f"},
			Usage:   "always update existing files",
		},
		&cli.BoolFlag{
			Name:    "existing",
			Aliases: []string{"ignore-non-existing"},
			Usage:   "skip creating new files on destination",
		},
		&cli.BoolFlag{
			Name:  "ignore-existing",
			Usage: "skip updating files that already exist on destination",
		},
		&cli.StringFlag{
			Name:  "files-from",
			Usage: "read list of object keys or directory prefixes to sync from FILE",
		},
		&cli.StringFlag{
			Name:  "style",
			Usage: "S3 addressing style: path or virtual-host (default: auto-detect from URL)",
		},
	})
}

func syncActionFlags() []cli.Flag {
	return addCategories("ACTION", []cli.Flag{
		&cli.BoolFlag{
			Name:  "dirs",
			Usage: "sync directories or holders",
		},
		&cli.BoolFlag{
			Name:  "preserve-meta",
			Usage: "preserve content-type and user-defined metadata (e.g. x-amz-meta-* headers) from source objects",
		},
		&cli.BoolFlag{
			Name:  "transform-meta",
			Usage: "transform user-defined metadata when migrating (with --preserve-meta): rename key ecs_meta_version to ecs-meta-version, and add last-modify-time from source LastModified (format: 2006-01-02 15:04:05)",
		},
		&cli.StringFlag{
			Name:  "db",
			Usage: "record sync results to MySQL database (e.g. mysql://user:pass@host:3306/dbname)",
		},
		&cli.StringSliceFlag{
			Name:  "db-record-status",
			Usage: "record only the specified object statuses to --db (default: copied,failed)",
			Value: cli.NewStringSlice("copied", "failed"),
		},
		&cli.BoolFlag{
			Name:  "scan",
			Usage: "scan-only mode: compare source and dest objects without copying, record results to --db",
		},
		&cli.BoolFlag{
			Name:  "scan-single",
			Usage: "scan a single bucket and record object metadata to --db via ListObjects only (no Head calls)",
		},
		&cli.BoolFlag{
			Name:  "flatten",
			Usage: "put all objects at the root of destination using their basename, ignoring source directory structure (conflicting basenames are reported as failed)",
		},
		&cli.StringFlag{
			Name:  "gate",
			Usage: "two-layer gate mode: auto (default: enable whenever --db is set; disabled automatically with --check-all; fall back to no gate with a warning if initialization fails), on (require the gate; incompatible with --check-all; fail the run if it cannot be initialized), off (never use the gate, keep --db detail records only)",
			Value: "auto",
		},
		&cli.StringFlag{
			Name:  "output",
			Usage: "output scan results to CSV file (use with --scan or --scan-single)",
		},
		&cli.BoolFlag{
			Name:  "full-key",
			Usage: "record the full object key (including the URL prefix) in --scan-single results, instead of keys relative to the prefix",
		},
		&cli.BoolFlag{
			Name:    "links",
			Aliases: []string{"l"},
			Usage:   "copy symlinks as symlinks",
		},
		&cli.BoolFlag{
			Name:  "inplace",
			Usage: "put directly to destination file instead of atomic download to temp/rename",
		},
		&cli.BoolFlag{
			Name:  "delete-src-after",
			Usage: "delete the source object after successful processing",
		},
		&cli.BoolFlag{
			Name:    "delete-dst",
			Aliases: []string{"deleteDst"},
			Usage:   "delete extraneous objects from destination",
		},
		&cli.BoolFlag{
			Name:  "check-all",
			Usage: "verify integrity of all files in source and destination (disables the two-layer gate for this run)",
		},
		&cli.BoolFlag{
			Name:  "check-new",
			Usage: "verify integrity of newly copied files",
		},
		&cli.BoolFlag{
			Name:  "check-change",
			Usage: "check if source file changes after sync",
		},
		&cli.Int64Flag{
			Name:  "max-failure",
			Value: -1,
			Usage: "max number of allowed failed files (-1 for unlimited)",
		},
		&cli.BoolFlag{
			Name:  "dry",
			Usage: "don't copy file",
		},
		&cli.StringFlag{
			Name:  "mountpoint",
			Usage: "the mount point for current volume (to follow symlink)",
		},
		&cli.BoolFlag{
			Name:  "enable-checkpoint",
			Usage: "enable checkpoint for resumable sync",
		},
		&cli.BoolFlag{
			Name:  "checkpoint-force-reset",
			Usage: "start from scratch and overwrite existing checkpoint",
		},
		&cli.DurationFlag{
			Name:  "checkpoint-interval",
			Value: 10 * time.Second,
			Usage: "interval to save checkpoint (default: 10s)",
		},
		&cli.StringFlag{
			Name:  "checkpoint-file",
			Usage: "checkpoint local DIRECTORY (must be a directory, auto-created if missing; the actual checkpoint file is auto-named inside it) instead of the destination storage; single-machine mode; requires --enable-checkpoint",
		},
	})
}

func syncStorageFlags() []cli.Flag {
	return addCategories("STORAGE", []cli.Flag{
		&cli.IntFlag{
			Name:    "threads",
			Aliases: []string{"p"},
			Value:   10,
			Usage:   "number of concurrent threads",
		},
		&cli.IntFlag{
			Name:  "list-threads",
			Value: 1,
			Usage: "number of threads to list objects",
		},
		&cli.IntFlag{
			Name:  "list-depth",
			Value: 1,
			Usage: "list the top N level of directories in parallel",
		},
		&cli.BoolFlag{
			Name:  "no-https",
			Usage: "donot use HTTPS",
		},
		&cli.StringFlag{
			Name:  "storage-class",
			Usage: "the storage class for destination",
		},
		&cli.StringFlag{
			Name:  "bwlimit",
			Usage: "limit bandwidth in Mbps (0 means unlimited)",
		},
		&cli.StringFlag{
			Name:  "traffic-control-url",
			Usage: "the url of the traffic control",
		},
		&cli.StringFlag{
			Name:  "encrypt-rsa-key",
			Usage: "path to RSA/SM2 private key (PEM) for encrypting destination",
		},
		&cli.StringFlag{
			Name:  "decrypt-rsa-key",
			Usage: "path to RSA/SM2 private key (PEM) for decrypting source",
		},
		&cli.StringFlag{
			Name:  "encrypt-algo",
			Value: object.AES256GCM_RSA,
			Usage: "encrypt algorithm (aes256gcm-rsa, chacha20-rsa, sm4gcm)",
		},
		&cli.StringFlag{
			Name:  "decrypt-algo",
			Value: object.AES256GCM_RSA,
			Usage: "decrypt algorithm (aes256gcm-rsa, chacha20-rsa, sm4gcm)",
		},
	})
}

func clusterFlags() []cli.Flag {
	return addCategories("CLUSTER", []cli.Flag{
		&cli.StringFlag{
			Name:   "manager",
			Usage:  "the manager address used only by the worker node",
			Hidden: true,
		},
		&cli.StringSliceFlag{
			Name:  "worker",
			Usage: "hosts (separated by comma) to launch worker",
		},
		&cli.StringFlag{
			Name:  "manager-addr",
			Usage: "the IP address to communicate with workers",
		},
	})
}

func supportHTTPS(name, endpoint string) bool {
	switch name {
	case "ufile":
		return !(strings.Contains(endpoint, ".internal-") || strings.HasSuffix(endpoint, ".ucloud.cn"))
	case "oss":
		return !(strings.Contains(endpoint, ".vpc100-oss") || strings.Contains(endpoint, "internal.aliyuncs.com"))
	case "s3":
		ps := strings.SplitN(strings.Split(endpoint, ":")[0], ".", 2)
		if len(ps) > 1 && net.ParseIP(ps[1]) != nil {
			return false
		}
	case "minio":
		return false
	}
	return true
}

// Check if uri is local file path
func isFilePath(uri string) bool {
	// check drive pattern when running on Windows
	if runtime.GOOS == "windows" &&
		len(uri) > 1 && (('a' <= uri[0] && uri[0] <= 'z') ||
		('A' <= uri[0] && uri[0] <= 'Z')) && uri[1] == ':' {
		return true
	}
	return !strings.Contains(uri, ":")
}

func extractToken(uri string) (string, string) {
	if submatch := regexp.MustCompile(`^.*:.*:.*(:.*)@.*$`).FindStringSubmatch(uri); len(submatch) == 2 {
		return strings.ReplaceAll(uri, submatch[1], ""), strings.TrimLeft(submatch[1], ":")
	}
	return uri, ""
}

func createSyncStorage(uri string, conf *sync.Config) (object.ObjectStorage, error) {
	// nolint:staticcheck
	uri = strings.TrimPrefix(uri, "sftp://")
	if !strings.Contains(uri, "://") {
		if isFilePath(uri) {
			absPath, err := filepath.Abs(uri)
			if err != nil {
				logger.Fatalf("invalid path %q: %s", uri, err.Error())
			}
			if !strings.HasPrefix(absPath, "/") { // Windows path
				absPath = "/" + strings.ReplaceAll(absPath, "\\", "/")
			}
			if strings.HasSuffix(uri, "/") {
				absPath += "/"
			}

			// Windows: file:///C:/a/b/c, Unix: file:///a/b/c
			uri = "file://" + absPath
		} else { // sftp
			var user string
			if strings.Contains(uri, "@") {
				parts := strings.Split(uri, "@")
				user = parts[0]
				uri = parts[1]
			}
			var pass string
			if strings.Contains(user, ":") {
				parts := strings.Split(user, ":")
				user = parts[0]
				pass = parts[1]
			}
			return object.CreateStorage("sftp", uri, user, pass, "")
		}
	}
	uri, token := extractToken(uri)
	u, err := url.Parse(uri)
	if err != nil {
		logger.Fatalf("Can't parse %q: %s", uri, err.Error())
	}
	user := u.User
	var accessKey, secretKey string
	if user != nil {
		accessKey = user.Username()
		secretKey, _ = user.Password()
	}
	name := strings.ToLower(u.Scheme)

	var endpoint string
	if name == "file" {
		endpoint = u.Path
	} else if name == "hdfs" {
		endpoint = u.Host
	} else if name == "jfs" {
		endpoint, err = url.PathUnescape(u.Host)
		if err != nil {
			return nil, fmt.Errorf("unescape %s: %s", u.Host, err)
		}
		if os.Getenv(endpoint) != "" {
			conf.Env[endpoint] = os.Getenv(endpoint)
		}
	} else if name == "nfs" {
		endpoint = u.Host + u.Path
	} else if !conf.NoHTTPS && supportHTTPS(name, u.Host) {
		endpoint = "https://" + u.Host
	} else {
		endpoint = "http://" + u.Host
	}

	isS3PathTypeUrl := isS3PathType(u.Host)
	switch conf.Style {
	case "path":
		isS3PathTypeUrl = true
	case "virtual-host":
		isS3PathTypeUrl = false
	}
	if name == "minio" || (name == "s3" && isS3PathTypeUrl) {
		// bucket name is part of path
		endpoint += u.Path
	}

	store, err := object.CreateStorage(name, endpoint, accessKey, secretKey, token)
	if name == "nfs" && err != nil {
		p := u.Path
		for err != nil && strings.Contains(err.Error(), "MNT3ERR_NOENT") {
			p = filepath.Dir(p)
			store, err = object.CreateStorage(name, u.Host+p, accessKey, secretKey, token)
		}
		if err == nil {
			store = object.WithPrefix(store, u.Path[len(p):])
		}
	}
	if err != nil {
		return nil, fmt.Errorf("create %s %s: %s", name, endpoint, err)
	}

	if conf.Links {
		if _, ok := store.(object.SupportSymlink); !ok {
			logger.Warnf("storage %q does not support symlink, ignore it", uri)
			conf.Links = false
		}
	}

	switch name {
	case "file", "nfs":
	case "minio":
		if strings.Count(u.Path, "/") > 1 {
			// skip bucket name
			store = object.WithPrefix(store, strings.SplitN(u.Path[1:], "/", 2)[1])
		}
	case "s3":
		if isS3PathTypeUrl && strings.Count(u.Path, "/") > 1 {
			store = object.WithPrefix(store, strings.SplitN(u.Path[1:], "/", 2)[1])
		} else if len(u.Path) > 1 {
			store = object.WithPrefix(store, u.Path[1:])
		}
	default:
		if len(u.Path) > 1 {
			store = object.WithPrefix(store, u.Path[1:])
		}
	}

	return store, nil
}

func isS3PathType(endpoint string) bool {
	//localhost[:8080] 127.0.0.1[:8080]  s3.ap-southeast-1.amazonaws.com[:8080] s3-ap-southeast-1.amazonaws.com[:8080]
	pattern := `^((localhost)|(s3[.-].*\.amazonaws\.com)|((1\d{2}|2[0-4]\d|25[0-5]|[1-9]\d|[1-9])\.((1\d{2}|2[0-4]\d|25[0-5]|[1-9]\d|\d)\.){2}(1\d{2}|2[0-4]\d|25[0-5]|[1-9]\d|\d)))?(:\d*)?$`
	return regexp.MustCompile(pattern).MatchString(endpoint)
}

func wrapSyncEncryptedStore(store object.ObjectStorage, keyPath, passphraseEnv, mode, algo string) (object.ObjectStorage, error) {
	if keyPath == "" {
		return store, nil
	}

	privKey, err := object.ParseRsaPrivateKeyFromPath(keyPath, os.Getenv(passphraseEnv))
	if err != nil {
		if errors.Is(err, object.ErrKeyNeedPasswd) {
			logger.Fatalf("%s key is password protected, please set %s environment variable", mode, passphraseEnv)
		}
		return nil, fmt.Errorf("load %s key: %w", mode, err)
	}

	encryptor, err := object.NewDataEncryptor(object.NewKeyEncryptor(privKey), algo)
	if err != nil {
		return nil, fmt.Errorf("create %sor: %w", mode, err)
	}

	return object.NewChunkedEncrypted(store, encryptor), nil
}

func doSync(c *cli.Context) error {
	// scan-single only needs 1 argument (SRC), normal sync needs 2 (SRC DST)
	if c.IsSet("scan-single") {
		setup0(c, 1, 2)
	} else {
		setup(c, 2)
	}
	if c.IsSet("include") && !c.IsSet("exclude") {
		logger.Warnf("The include option needs to be used with the exclude option, otherwise the result of the current sync may not match your expectations")
	}
	config := sync.NewConfigFromCli(c)
	cliCtx = c
	if config.Manager != "" {
		logger.Debugf("worker process start")
	}
	// Windows support `\` and `/` as its separator, Unix only use `/`
	srcURL := c.Args().Get(0)
	dstURL := c.Args().Get(1)
	// scan-single only needs one URL
	if config.ScanSingle && dstURL == "" {
		dstURL = srcURL
	}
	if runtime.GOOS == "windows" {
		if !strings.Contains(srcURL, "://") {
			srcURL = strings.ReplaceAll(srcURL, "\\", "/")
		}
		if !strings.Contains(dstURL, "://") {
			dstURL = strings.ReplaceAll(dstURL, "\\", "/")
		}
	}
	if !config.ScanSingle && strings.HasSuffix(srcURL, "/") != strings.HasSuffix(dstURL, "/") {
		logger.Fatalf("SRC and DST should both end with path separator or not!")
	}
	if c.Bool("flatten") {
		// Flatten is a standalone Head-driven mode: destination keys cannot be
		// mapped back to original source paths, so modes that iterate or verify
		// the destination are unsupported. Worker processes would each hold a
		// partial conflict map, missing conflicts. --start/--end,
		// --checkpoint-file/--enable-checkpoint and --files-from are silently
		// ignored by flatten, so reject them.
		for _, f := range []string{"delete-dst", "delete-src-after", "check-all", "check-new", "scan", "scan-single", "dirs", "worker", "manager", "start", "end", "checkpoint-file", "enable-checkpoint", "files-from"} {
			if c.IsSet(f) {
				return fmt.Errorf("--flatten cannot be used with --%s", f)
			}
		}
	}
	if config.Scan || config.ScanSingle {
		// scan / scan-single 只做双 List 归并对比（或单桶清单），不会按 --files-from
		// 枚举、不会受 --limit / --max-failure 约束、也不会写 checkpoint。静默忽略
		// 会让人以为"只扫 10 个对象"或"能断点续扫"，直接拒绝更安全。
		for _, f := range []string{"files-from", "limit", "max-failure", "enable-checkpoint", "checkpoint-file", "checkpoint-force-reset", "checkpoint-interval"} {
			if c.IsSet(f) {
				return fmt.Errorf("--%s cannot be used with --scan/--scan-single: scan modes only compare listings and do not honor it", f)
			}
		}
	}
	if c.IsSet("list-threads") && c.Int("list-threads") < 1 {
		// 0 会让 concurrentList 变成无缓冲 channel，startProducer 第一次发送就永久
		// 阻塞；负数直接 make(chan) panic。
		return fmt.Errorf("--list-threads must be >= 1, got %d", c.Int("list-threads"))
	}
	if c.Bool("enable-checkpoint") && c.Duration("checkpoint-interval") <= 0 {
		return fmt.Errorf("--checkpoint-interval must be > 0 when --enable-checkpoint is set, got %s", c.Duration("checkpoint-interval"))
	}
	if c.Bool("dry") && (c.IsSet("db") || config.DbDSN != "") {
		// --dry 承诺"不写任何东西"，但 --db 会让程序写两类持久化状态：
		//   1. 两层 gate 的 gate 表 —— producer 侧的 RecordSkip 不受 worker 的 Dry 分支保护，
		//      会把 status=success 的记录改写成 skipped，下一轮 firstGate 因 status != success
		//      永久放行第二层，第一层快速路径对这些对象不可恢复地失效；
		//   2. 明细表的 job 行与对象明细。
		// 与其给每条写路径补 Dry 守卫，不如直接禁止这个组合：dry-run 的价值是预览，
		// 预览结果本来就该只出现在终端/CSV 里。
		return fmt.Errorf("--dry cannot be used with --db: a dry run must not write to the database " +
			"(it would rewrite gate records and job rows); drop --db, or drop --dry to run for real")
	}
	switch config.Style {
	case "path":
		t := true
		object.SetDefaultPathStyle(&t)
		defer object.ResetDefaultPathStyle()
	case "virtual-host":
		t := false
		object.SetDefaultPathStyle(&t)
		defer object.ResetDefaultPathStyle()
	case "":
	default:
		logger.Fatalf("invalid --style value %q, supported: path, virtual-host", config.Style)
	}
	src, err := createSyncStorage(srcURL, config)
	if err != nil {
		return err
	}
	defer object.Shutdown(src)
	dst, err := createSyncStorage(dstURL, config)
	if err != nil {
		return err
	}
	defer object.Shutdown(dst)
	if config.StorageClass != "" {
		if os, ok := dst.(object.SupportTier); ok {
			tiers := object.NewTiers(config.StorageClass)
			if err := os.SetTier(tiers); err != nil {
				logger.Warnf("Set storage tier: %s", err)
			}
		}
	}
	src, err = wrapSyncEncryptedStore(src, c.String("decrypt-rsa-key"), "JFS_DECRYPT_RSA_PASSPHRASE", "decrypt", c.String("decrypt-algo"))
	if err != nil {
		return err
	}
	dst, err = wrapSyncEncryptedStore(dst, c.String("encrypt-rsa-key"), "JFS_ENCRYPT_RSA_PASSPHRASE", "encrypt", c.String("encrypt-algo"))
	if err != nil {
		return err
	}

	if config.Manager == "" && !config.Dry {
		var srcPath, dstPath string
		if strings.HasPrefix(src.String(), "file://") {
			srcPath = src.String()
		}
		if strings.HasPrefix(dst.String(), "file://") {
			dstPath = dst.String()
		}
		srcPath = utils.RemovePassword(srcPath)
		dstPath = utils.RemovePassword(dstPath)
		registry := prometheus.NewRegistry()
		config.Registerer = prometheus.WrapRegistererWithPrefix("juicefs_sync_",
			prometheus.WrapRegistererWith(prometheus.Labels{"cmd": "sync", "pid": strconv.Itoa(os.Getpid())}, registry))
		config.Registerer.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
		config.Registerer.MustRegister(collectors.NewGoCollector())
		metricsAddr, stopMetrics := exposeMetrics(c, config.Registerer, registry)
		if stopMetrics != nil {
			defer stopMetrics()
		}
		if c.IsSet("consul") {
			metadata := make(map[string]string)
			metadata["src"] = srcPath
			metadata["dst"] = dstPath
			metadata["pid"] = strconv.Itoa(os.Getpid())
			metric.RegisterToConsul(c.String("consul"), metricsAddr, metadata)
		}
	}
	return sync.Sync(src, dst, config)
}
