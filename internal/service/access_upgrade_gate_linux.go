//go:build linux

package service

import (
	"io"
	"os"
)

var runningAccessDigest = accessExecutableDigest(func() (io.ReadCloser, error) {
	return os.Open("/proc/self/exe")
})

func accessPlatformUpgradeCommitted() bool {
	return (accessUpgradeGate{
		dir: accessUpgradeDirectory, readFile: os.ReadFile, exeDigest: runningAccessDigest,
		syncDir: func(path string) error {
			d, err := os.Open(path)
			if err != nil {
				return err
			}
			err = d.Sync()
			closeErr := d.Close()
			if err != nil {
				return err
			}
			return closeErr
		},
	}).committed()
}
