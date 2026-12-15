package sync

import "testing"

type dirScanTestObj struct {
	*metaTestObj
}

func (o *dirScanTestObj) IsDir() bool { return true }

func TestSkipScanDir(t *testing.T) {
	dir := &dirScanTestObj{metaTestObj: &metaTestObj{key: "dirA/"}}
	file := &metaTestObj{key: "dirA/file.txt"}
	if !skipScanDir(dir, &Config{}) {
		t.Fatal("directory entry should be skipped by default in scan modes")
	}
	if skipScanDir(dir, &Config{Dirs: true}) {
		t.Fatal("directory entry should be kept when --dirs is enabled")
	}
	if skipScanDir(file, &Config{}) {
		t.Fatal("regular object must not be skipped")
	}
}
