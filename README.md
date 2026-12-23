Native Go Zookeeper Client Library
===================================

[![GoDoc](https://godoc.org/github.com/go-zookeeper/zk?status.svg)](https://godoc.org/github.com/go-zookeeper/zk)
[![unittest](https://github.com/go-zookeeper/zk/actions/workflows/unittest.yaml/badge.svg?branch=master&event=push)](https://github.com/go-zookeeper/zk/actions/workflows/unittest.yaml)
[![Coverage Status](https://img.shields.io/codecov/c/github/go-zookeeper/zk/master)](https://codecov.io/gh/go-zookeeper/zk/branch/master)

Requirements
------------

Go 1.25 or later. The client is tested against ZooKeeper 3.8 and 3.9.

Usage
-----

```go
conn, events, err := zk.ConnectContext(ctx, []string{"127.0.0.1"}, 10*time.Second, zk.WithSlog(slog.Default()))
```

Cancelling `ctx` closes the connection; `zk.Connect` is the same without a context.
Every operation except `lock.Unlock` has a variant that takes a context, such as
`conn.GetContext` and `lock.LockContext`.

Good to know:

* After an outage longer than the session timeout during which every server refused the
  client, the client stops insisting on servers that are as recent as the last one it was
  connected to. That lets it recover if the ensemble lost its data. If the session did survive,
  the client may briefly see older data, until the server it is connected to has caught up, and
  watches may fire without a change.
* A session that expires is replaced by a new one on the same `Conn`. All watches end with
  `ErrSessionExpired` then, and locks and other ephemeral nodes are gone.
* If the server rejects credentials when they are sent again after a reconnect, there is an
  event with `StateAuthFailed`, and waiting requests fail with `ErrAuthFailed`. The client keeps
  trying to reconnect.
* Host names are resolved again whenever all servers have been tried without success.

Testing
-------

* `go test ./...` runs the tests that don't need a server, and skips the others unless
  ZooKeeper is found in `./zookeeper` or `ZOOKEEPER_BIN_PATH`. The reconfiguration tests also
  need its version in `ZK_VERSION`.
* `e2e/run.sh` (or `make e2e`) runs everything, with the race detector, in a container that brings its own
  ZooKeeper. It needs nothing but podman; select a version with `ZK_VERSION=3.8.8 e2e/run.sh`.
* `make test` downloads ZooKeeper and runs everything on the host, which needs Java and a C
  compiler.
* `e2e/server.sh up` and `e2e/server.sh down` start and stop a standalone server on `127.0.0.1:2181`.

License
-------

3-clause BSD. See [LICENSE](LICENSE) file.
