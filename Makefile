.PHONY: test race vet compile-check lint python actionlint vulncheck check pre-push integration
export GOWORK := off

# The library supports this Go release and later. go downloads it when needed.
OLDEST_GO := go$(shell awk '/^go / {print $$2}' go.mod)
tool_version = $(shell python3 .github/scripts/tool_versions.py $(1))
# The other modules hold test and development tools.
MODULES := integration/fixture tools/msgrcap tools/quality
# Native tests need a Ceph cluster. tests.py runs them.
WITHOUT_CEPH := -skip '^Test(Ceph|RGWNative)\w*Integration$$'

# Everything that needs no Docker. The other modules test files of the whole
# repository, whose changes go does not see, so their results are never reused.
test:
	CGO_ENABLED=0 GOTOOLCHAIN=$(OLDEST_GO) go test -mod=readonly $(WITHOUT_CEPH) ./...
	set -e; for module in $(MODULES); do CGO_ENABLED=0 go -C $$module test -count=1 -mod=readonly $(WITHOUT_CEPH) ./...; done

race:
	CGO_ENABLED=1 go test -mod=readonly -race $(WITHOUT_CEPH) ./...
	CGO_ENABLED=1 go -C integration/fixture test -count=1 -mod=readonly -race $(WITHOUT_CEPH) ./...

vet:
	test -z "$$(gofmt -l . | tee /dev/stderr)"
	set -e; for module in . $(MODULES); do CGO_ENABLED=0 go -C $$module vet -mod=readonly ./...; done

# The library stays pure Go with one dependency, every fuzz target is listed for
# the weekly run, and the benchmarks still run.
compile-check:
	CGO_ENABLED=0 GOTOOLCHAIN=$(OLDEST_GO) go build -mod=readonly ./...
	CGO_ENABLED=0 python3 tools/product_dependencies.py
	CGO_ENABLED=0 python3 tools/fuzz_targets.py verify
	CGO_ENABLED=0 python3 tools/benchmarks.py --iterations 1

# golangci-lint with .golangci.yml. tools/quality/lintcalibration/tools.json
# pins its release.
lint:
	set -e; for module in . $(MODULES); do (cd $$module && golangci-lint run --timeout=15m ./...); done

python:
	python3 -m unittest discover -s .github/scripts -p 'test_*.py'
	python3 -m unittest discover -s tools -p 'test_*.py'

# Syntax of the workflows. actionlint does not know the keys cache-mode and queue yet.
actionlint:
	GOTOOLCHAIN=auto go run github.com/rhysd/actionlint/cmd/actionlint@$(call tool_version,actionlint) -shellcheck= -pyflakes= \
		-ignore 'unexpected key "cache-mode" for "(workflow|job)" section' \
		-ignore 'unexpected key "queue" for "concurrency" section'

check: test race vet compile-check

# What Code checks runs on a pull request, except the vulnerability scan.
pre-push: check lint python actionlint

# Native tests start real clusters with Docker. TESTS takes the words of
# tests.py: smoke, all, an area such as osd, or test names such as 'TestCephMap*'.
#   make integration TESTS=osd RELEASE=20.2.4
TESTS ?= smoke
RELEASE ?=
integration:
	set -f; python3 .github/scripts/tests.py run $(TESTS) $(if $(RELEASE),--release $(RELEASE))

# govulncheck's JSON mode exits 0 even with findings, so check_vulns.py applies
# the policy: a vulnerable symbol or package that the code reaches fails, one
# only in a required module is listed. Each scan is a module and a platform.
GOVULNCHECK ?= golang.org/x/vuln/cmd/govulncheck@$(call tool_version,govulncheck)
VULNCHECK_DIR ?= artifacts/vulncheck
VULNCHECK_SCANS ?= $(foreach platform,linux/amd64 linux/arm64 darwin/arm64 windows/amd64,.:$(platform)) $(MODULES:=:linux/amd64)

vulncheck:
	mkdir -p $(VULNCHECK_DIR)/bin
	GOBIN=$(abspath $(VULNCHECK_DIR)/bin) GOFLAGS= go install $(GOVULNCHECK)
	status=0; for scan in $(VULNCHECK_SCANS); do \
		module=$${scan%:*} platform=$${scan#*:}; \
		result=$(abspath $(VULNCHECK_DIR))/$$(echo "$$scan" | tr ./: ---).json; \
		echo "== govulncheck $$module for $$platform"; \
		(cd $$module && GOOS=$${platform%/*} GOARCH=$${platform#*/} CGO_ENABLED=0 GOFLAGS=-mod=readonly \
			$(abspath $(VULNCHECK_DIR))/bin/govulncheck -format json -test ./...) > $$result || status=1; \
		python3 .github/scripts/check_vulns.py $$result || status=1; \
	done; exit $$status
