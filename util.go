package zk

import (
	"crypto/sha1"
	"encoding/base64"
	"math/rand/v2"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"unicode/utf8"
)

// AuthACL produces an ACL list containing a single ACL which uses the
// provided permissions, with the scheme "auth", and ID "", which is used
// by ZooKeeper to represent any authenticated user.
func AuthACL(perms int32) []ACL {
	return []ACL{{perms, "auth", ""}}
}

// WorldACL produces an ACL list containing a single ACL which uses the
// provided permissions, with the scheme "world", and ID "anyone", which
// is used by ZooKeeper to represent any user at all.
func WorldACL(perms int32) []ACL {
	return []ACL{{perms, "world", "anyone"}}
}

// DigestACL produces an ACL list containing a single ACL which uses the
// provided permissions, with the scheme "digest", and the ID derived from
// user and password.
func DigestACL(perms int32, user, password string) []ACL {
	sum := sha1.Sum([]byte(user + ":" + password))
	digest := base64.StdEncoding.EncodeToString(sum[:])
	return []ACL{{perms, "digest", user + ":" + digest}}
}

// FormatServers takes a slice of addresses, and makes sure they are in a format
// that resembles <addr>:<port>. If the server has no port provided, the
// DefaultPort constant is added to the end. Surrounding whitespace is removed. IPv6 addresses without a port may be
// given with or without brackets.
func FormatServers(servers []string) []string {
	srvs := make([]string, len(servers))
	for i, addr := range servers {
		addr = strings.TrimSpace(addr)
		srvs[i] = addr
		host := strings.TrimSuffix(strings.TrimPrefix(addr, "["), "]")
		if _, err := netip.ParseAddr(host); err == nil || !strings.Contains(addr, ":") {
			srvs[i] = net.JoinHostPort(host, strconv.Itoa(DefaultPort))
		}
	}
	return srvs
}

// stringShuffle randomizes the order of a slice of strings
func stringShuffle(s []string) {
	rand.Shuffle(len(s), func(i, j int) { s[i], s[j] = s[j], s[i] })
}

// validatePath will make sure a path is valid before sending the request
func validatePath(path string, isSequential bool) error {
	if path == "" {
		return ErrInvalidPath
	}

	if path[0] != '/' {
		return ErrInvalidPath
	}

	n := len(path)
	if n == 1 {
		// path is just the root
		return nil
	}

	if !isSequential && path[n-1] == '/' {
		return ErrInvalidPath
	}

	// Start at rune 1 since we already know that the first character is
	// a '/'.
	for i, w := 1, 0; i < n; i += w {
		r, width := utf8.DecodeRuneInString(path[i:])
		switch {
		case r == '\u0000':
			return ErrInvalidPath
		case r == '/':
			last, _ := utf8.DecodeLastRuneInString(path[:i])
			if last == '/' {
				return ErrInvalidPath
			}
		case r == '.':
			last, lastWidth := utf8.DecodeLastRuneInString(path[:i])

			// Check for double dot
			if last == '.' {
				last, _ = utf8.DecodeLastRuneInString(path[:i-lastWidth])
			}

			if last == '/' {
				// The server appends a number to the last name of a sequential path.
				if i+1 == n {
					if !isSequential {
						return ErrInvalidPath
					}
				} else if path[i+1] == '/' {
					return ErrInvalidPath
				}
			}
		case r >= '\u0000' && r <= '\u001f',
			r >= '\u007f' && r <= '\u009f',
			r >= '\ue000' && r <= '\uf8ff',
			r >= '\ufff0': // Java's UTF-16 surrogates, which stand for anything above U+FFFF, are invalid too
			return ErrInvalidPath
		}
		w = width
	}
	return nil
}
