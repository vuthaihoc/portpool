//go:build !unix

package config

import "sync"

// Chỉ khóa trong một tiến trình. Gateway được hỗ trợ trên Linux và macOS.
var lockMu sync.Mutex

func lockFile(string) (func(), error) {
	lockMu.Lock()
	return lockMu.Unlock, nil
}
