# make file to hold the logic of build and test setup
ZK_VERSION ?= 3.9.7
# some tests depend on the version
export ZK_VERSION

# Apache changed the name of the archive in version 3.5.x and seperated out
# src and binary packages
ZK_MINOR_VER=$(word 2, $(subst ., ,$(ZK_VERSION)))
ifeq ($(shell test $(ZK_MINOR_VER) -le 4; echo $$?),0)
  ZK = zookeeper-$(ZK_VERSION)
else
  ZK = apache-zookeeper-$(ZK_VERSION)-bin
endif
ZK_URL = "https://archive.apache.org/dist/zookeeper/zookeeper-$(ZK_VERSION)/$(ZK).tar.gz"

PACKAGES := $(shell go list ./... | grep -v examples)

.DEFAULT_GOAL := test

$(ZK):
	wget -O $(ZK).tar.gz $(ZK_URL)
	wget -O - $(ZK_URL).sha512 | shasum -a 512 -c -
	tar -zxf $(ZK).tar.gz
	rm $(ZK).tar.gz

# phony, so that the link follows ZK_VERSION
.PHONY: zookeeper
zookeeper: $(ZK)
	# we link to a standard directory path so then the tests dont need to find based on version
	# in the test code. this allows backward compatable testing.
	ln -sfn $(ZK) zookeeper

.PHONY: setup
setup: zookeeper

.PHONY: lint
lint:
	@unformatted=$$(gofmt -l .); test -z "$$unformatted" || { echo "not formatted: $$unformatted"; exit 1; }
	go vet ./...

.PHONY: build
build:
	go build ./...

.PHONY: unittest
unittest:
	go test -timeout 500s -v -race -covermode atomic -skip=Integration ./...

.PHONY: test
test: build zookeeper
	ZOOKEEPER_BIN_PATH=$(CURDIR)/zookeeper/bin go test -timeout 500s -v -race -covermode atomic -coverprofile=profile.cov $(PACKAGES)

# Run all tests in a container that brings its own Go, Java and ZooKeeper.
.PHONY: e2e
e2e:
	./e2e/run.sh $(TESTFLAGS)

# A standalone server on localhost to develop against.
.PHONY: zk-up zk-down
zk-up:
	./e2e/server.sh up
zk-down:
	./e2e/server.sh down

.PHONY: clean
clean:
	rm -f apache-zookeeper-*.tar.gz
	rm -f zookeeper-*.tar.gz
	rm -rf apache-zookeeper-*/
	rm -rf zookeeper-*/
	rm -f zookeeper
	rm -f profile.cov
