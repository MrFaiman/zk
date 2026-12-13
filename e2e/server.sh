#!/bin/sh
# Starts or stops a standalone ZooKeeper on localhost to develop against.
set -eu

engine=${CONTAINER_ENGINE:-podman}
name=go-zk-server
port=${ZK_PORT:-2181}

case ${1:-} in
up)
	"$engine" rm -f "$name" >/dev/null 2>&1 || true
	"$engine" run -d --name "$name" -p "127.0.0.1:$port:2181" \
		-e ZOO_4LW_COMMANDS_WHITELIST='*' \
		"docker.io/library/zookeeper:${ZK_VERSION:-3.9.7}" >/dev/null
	for _ in $(seq 30); do
		if "$engine" exec "$name" zkServer.sh status >/dev/null 2>&1; then
			echo "ZooKeeper is listening on 127.0.0.1:$port"
			exit 0
		fi
		sleep 1
	done
	echo "ZooKeeper did not start, see: $engine logs $name" >&2
	exit 1
	;;
down)
	"$engine" rm -f "$name"
	;;
*)
	echo "usage: $0 up|down" >&2
	exit 2
	;;
esac
