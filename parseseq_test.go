package zk

import (
	"fmt"
	"math/rand/v2"
	"regexp"
	"strconv"
	"testing"
)

// TestParseSeqMatchesRegexp compares parseSeq with the expression that defines
// what lock nodes look like.
func TestParseSeqMatchesRegexp(t *testing.T) {
	re := regexp.MustCompile(`(?:(?:^|[-/])lock-|__r?lock__)(-?\d+)$`)
	parts := []string{"lock-", "lock", "-", "/", "_", "__", "r", "__lock__", "__rlock__", "0", "42", "-7", "99999999999999999999", "x", "\n", "\u0663", "\xff"}
	valid := 0
	for range 200_000 {
		s := ""
		for range rand.N(7) {
			s += parts[rand.N(len(parts))]
		}
		var want int
		var wantErr error
		if m := re.FindStringSubmatch(s); m != nil {
			want, wantErr = strconv.Atoi(m[1])
			valid++
		} else {
			wantErr = fmt.Errorf("zk: %q is not a lock node", s)
		}
		got, err := parseSeq(s)
		if got != want || fmt.Sprint(err) != fmt.Sprint(wantErr) {
			t.Fatalf("parseSeq(%q) = %d, %v; want %d, %v", s, got, err, want, wantErr)
		}
	}
	if valid < 1000 {
		t.Errorf("only %d valid names", valid)
	}
}
