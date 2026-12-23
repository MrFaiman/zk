package zk

import "testing"

func TestFormatServers(t *testing.T) {
	t.Parallel()
	servers := []string{"127.0.0.1:2181", "127.0.0.42", "127.0.42.1:8811", "host", "host:1", "::1", "[::1]", "[::1]:1", "fe80::1%eth0", " host:1 "}
	r := []string{"127.0.0.1:2181", "127.0.0.42:2181", "127.0.42.1:8811", "host:2181", "host:1", "[::1]:2181", "[::1]:2181", "[::1]:1", "[fe80::1%eth0]:2181", "host:1"}
	for i, s := range FormatServers(servers) {
		if s != r[i] {
			t.Errorf("%v should equal %v", s, r[i])
		}
	}
}

func TestValidatePath(t *testing.T) {
	tt := []struct {
		path  string
		seq   bool
		valid bool
	}{
		{"/this is / a valid/path", false, true},
		{"/", false, true},
		{"", false, false},
		{"not/valid", false, false},
		{"/ends/with/slash/", false, false},
		{"/sequential/", true, true},
		{"/test\u0000", false, false},
		{"/double//slash", false, false},
		{"/single/./period", false, false},
		{"/./first", false, false},
		{"/../first", false, false},
		{"/.", false, false},
		{"/.", true, true}, // the server appends a number
		{"/a/..", true, true},
		{"/a/./b", true, false},
		{"/é.", false, true},
		{"/é/./b", false, false},
		{"/double/../period", false, false},
		{"/double/..ok/period", false, true},
		{"/double/alsook../period", false, true},
		{"/double/period/at/end/..", false, false},
		{"/name/with.period", false, true},
		{"/test\u0001", false, false},
		{"/test\u001f", false, false},
		{"/test\u0020", false, true}, // first allowable
		{"/test\u007e", false, true}, // last valid ascii
		{"/test\u007f", false, false},
		{"/test\u009f", false, false},
		{"/test\uf8ff", false, false},
		{"/test\uffef", false, true},
		{"/test\ufff0", false, false},
		{"/test\uffff", false, false},
		{"/test\ud7ff", false, true},
		{"/test\ue000", false, false},
		{"/test\U0001f600", false, false},
	}

	for _, tc := range tt {
		err := validatePath(tc.path, tc.seq)
		if (err != nil) == tc.valid {
			t.Errorf("failed to validate path %q", tc.path)
		}
	}
}
