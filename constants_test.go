package zk

import (
	"fmt"
	"testing"
)

func TestModeString(t *testing.T) {
	if fmt.Sprintf("%v", ModeUnknown) != "unknown" {
		t.Errorf("unknown value should be 'unknown'")
	}

	if fmt.Sprintf("%v", ModeLeader) != "leader" {
		t.Errorf("leader value should be 'leader'")
	}

	if fmt.Sprintf("%v", ModeFollower) != "follower" {
		t.Errorf("follower value should be 'follower'")
	}

	if fmt.Sprintf("%v", ModeStandalone) != "standalone" {
		t.Errorf("standlone value should be 'standalone'")
	}
}

// All codes of KeeperException.Code as of ZooKeeper 3.9.
func TestErrCodes(t *testing.T) {
	codes := []ErrCode{
		-1, -2, -3, -4, -5, -6, -7, -8, -12, -13, -14,
		-100, -101, -102, -103, -108, -110, -111, -112, -113, -114, -115, -118,
		-119, -120, -121, -122, -123, -124, -125, -127,
	}
	seen := make(map[error]ErrCode)
	for _, code := range codes {
		err, ok := errCodeToError[code]
		if !ok || err == nil {
			t.Errorf("no error for code %d", code)
			continue
		}
		if other, dup := seen[err]; dup {
			t.Errorf("codes %d and %d share the error %q", code, other, err)
		}
		seen[err] = code
	}
	if err := ErrCode(-6).toError(); err != ErrUnimplemented {
		t.Errorf("got %v, want %v", err, ErrUnimplemented)
	}
	if err := ErrCode(0).toError(); err != nil {
		t.Errorf("got %v for OK", err)
	}
	if err := ErrCode(-9999).toError(); err == nil {
		t.Error("no error for an unknown code")
	}
}
