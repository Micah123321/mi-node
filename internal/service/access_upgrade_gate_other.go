//go:build !linux

package service

func accessPlatformUpgradeCommitted() bool { return false }
