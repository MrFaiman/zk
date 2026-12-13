#!/bin/sh
# Runs all tests with the race detector, including the integration tests against
# real ZooKeeper servers, in a container. Arguments are passed to go test:
#
#	ZK_VERSION=3.8.8 e2e/run.sh -v -run Lock
set -eu

engine=${CONTAINER_ENGINE:-podman}
zk_version=${ZK_VERSION:-3.9.7}
go_version=${GO_VERSION:-1.27}
image=localhost/go-zk-e2e:$zk_version-go$go_version
root=$(cd "$(dirname "$0")/.." && pwd)

"$engine" build -q -t "$image" \
	--build-arg GO_VERSION="$go_version" --build-arg ZK_VERSION="$zk_version" \
	-f "$root/e2e/Containerfile" "$root/e2e"

exec "$engine" run --rm --security-opt label=disable \
	-v "$root":/src -v go-zk-cache:/root/.cache \
	"$image" go test -timeout 900s -race "$@" ./...
