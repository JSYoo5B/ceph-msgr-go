#!/usr/bin/env bash
# Run from the module root. CI selects one phase per step and owns uploads.
set -euo pipefail
export GOWORK=off CGO_ENABLED=0
if [[ -z ${RUNNER_TEMP:-} ]]; then
    RUNNER_TEMP=$(mktemp -d)
    export RUNNER_TEMP
    trap 'rm -rf "$RUNNER_TEMP"' EXIT
fi

# The evidence file and the Go exit status survive an annotation failure.
events() {
    local log="$RUNNER_TEMP/$1-tests.jsonl" result=0
    shift
    "$@" > "$log" 2>&1 || result=$?
    if [[ $result != 0 ]]; then
        python3 tools/go_test_annotations.py "$log" "$result" || cat "$log"
    fi
    return "$result"
}

case "${1:-all}" in
    tools)
        python3 -m unittest discover -s tools -p 'test_*.py' --durations 20
        python3 tools/scenario_plan.py validate
        python3 tools/benchmarks.py --iterations 1
        ;;
    format)
        go version | grep -F ' go1.25.0 '
        files=$(git ls-files -z '*.go' | xargs -0 "$(go env GOROOT)/bin/gofmt" -l)
        if test -n "$files"; then printf '%s\n' "$files"; exit 1; fi
        ;;
    build)
        go build -mod=readonly ./...
        go vet -mod=readonly ./...
        python3 tools/product_dependencies.py
        ;;
    unit|race)
        race=
        if [[ $1 == race ]]; then
            export CGO_ENABLED=1
            race=-race
        fi
        packages=$(go list -mod=readonly ./... | sed '\|/integration$|d')
        test -n "$packages"
        events "$1" go test -mod=readonly -count=1 -json -fullpath $race $packages
        ;;
    cluster-free)
        export CGO_ENABLED=1
        selector=$(python3 tools/cluster_free_tests.py selector)
        go test -mod=readonly -race -count=1 -v -run "$selector" ./integration | tee "$RUNNER_TEMP/cluster-free.log"
        python3 tools/cluster_free_tests.py verify --log "$RUNNER_TEMP/cluster-free.log"
        ;;
    fuzz)
        python3 tools/fuzz_targets.py verify
        ;;
    workflows)
        python3 tools/workflow_lint.py
        ;;
    fixture-build)
        go -C integration/fixture build -mod=readonly -o "$RUNNER_TEMP/fixture-build/" ./...
        go -C integration/fixture vet -mod=readonly ./...
        ;;
    fixture)
        events fixture go -C integration/fixture test -mod=readonly -count=1 -json -fullpath ./...
        ;;
    merge-proof)
        python3 -m unittest discover -s tools -p 'test_merge_proof.py' -v --durations 20 2>&1 | tee "$RUNNER_TEMP/merge-proof.log"
        test "$(tail -n 1 "$RUNNER_TEMP/merge-proof.log")" = OK
        ;;
    tooling)
        for module in tools/msgrcap tools/msgrcap/providercap; do
            go -C "$module" vet -mod=readonly ./...
            go -C "$module" test -mod=readonly -count=1 ./...
        done
        go -C tools/quality test -mod=readonly ./...
        python3 -m unittest discover -s .github/scripts -p 'test_*.py'
        ;;
    lint)
        cd "${2:?module}"
        golangci-lint run --timeout=10m --output.text.path=stdout --output.json.path="$RUNNER_TEMP/lint.json" ./...
        ;;
    scanner)
        GOBIN="$RUNNER_TEMP/quality-bin" go install golang.org/x/vuln/cmd/govulncheck@v1.9.0
        ;;
    scan)
        module=${2:?module}
        target=${3:?platform}
        policy=${4:?policy}
        policy_flag=
        if [[ $policy == compatibility && $module == . && $target == linux/amd64 ]]; then
            policy_flag=--minimum-stdlib-advisory
        elif [[ $policy != security ]]; then
            echo "Invalid scan policy for $module on $target" >&2
            exit 1
        fi
        (cd "$module" && GOOS="${target%/*}" GOARCH="${target#*/}" "$RUNNER_TEMP/quality-bin/govulncheck" -test -format json ./...) > "$RUNNER_TEMP/vulnerabilities.json"
        result=0
        python3 .github/scripts/check_vulns.py "$RUNNER_TEMP/vulnerabilities.json" $policy_flag 2>&1 | tee "$RUNNER_TEMP/vulnerabilities.txt" || result=$?
        if [[ -n ${GITHUB_STEP_SUMMARY:-} ]]; then
            cat "$RUNNER_TEMP/vulnerabilities.txt" >> "$GITHUB_STEP_SUMMARY"
        fi
        exit "$result"
        ;;
    all)
        bash "$0" tools
        for phase in format build unit race cluster-free fuzz workflows; do
            GOTOOLCHAIN=go1.25.0 bash "$0" "$phase"
        done
        for phase in fixture-build fixture tooling; do
            bash "$0" "$phase"
        done
        for module in . integration/fixture tools/quality; do
            bash "$0" lint "$module"
        done
        bash "$0" scanner
        python3 .github/scripts/scan_matrix.py
        ;;
    *)
        echo "Unknown check: $1" >&2
        exit 2
        ;;
esac
