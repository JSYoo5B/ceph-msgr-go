#!/bin/sh
# Development-only Linux fixture for Windows-native Go test executables.
# The Windows driver owns the output directory and the imported WSL distro.
set -eu

usage() {
    echo 'usage: windows-fixture.sh start OUTPUT_PATH DIAGNOSTICS_PATH ROW' >&2
    echo '       windows-fixture.sh hold|diagnostics|finish|stop OUTPUT_PATH [DIAGNOSTICS_PATH]' >&2
    exit 2
}
test "$#" -ge 2 || usage
action=$1
case "$action" in
    start) test "$#" -eq 4 || usage ;;
    hold|diagnostics|finish|stop) test "$#" -le 3 || usage ;;
    *) usage ;;
esac
test -d "$2" || { echo 'fixture output directory does not exist' >&2; exit 2; }
out=$(CDPATH='' cd -- "$2" && pwd)
project_root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
image=quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9

read_provider() {
    test -f "$out/provider.pid" || return 1
    provider_pid=$(cat "$out/provider.pid")
    case "$provider_pid" in ''|*[!0-9]*)
        echo 'invalid fixture controller process ID' >&2
        exit 2
    esac
    test "$provider_pid" -gt 0 || exit 2
}

# request MARKER DONE SECONDS STEP asks the running controller for one step
# and exits when the controller publishes DONE. The controller stopping or
# exiting first, or the bound, fails the request.
request() {
    read_provider || { echo 'fixture controller was not launched' >&2; exit 1; }
    test ! -f "$out/provider.unstarted" || { echo 'fixture controller exited before acquiring fixture resources' >&2; exit 1; }
    rm -f "$out/$2"
    touch "$out/$1"
    deadline=$(($(date +%s) + $3))
    while ! test -f "$out/$2"; do
        test "$(date +%s)" -lt "$deadline" || { echo "fixture controller $action timed out" >&2; exit 1; }
        test ! -f "$out/provider.stopped" || { echo "fixture controller stopped before $4" >&2; exit 1; }
        kill -0 "$provider_pid" 2>/dev/null || { echo "fixture controller exited before $4" >&2; exit 1; }
        sleep 1
    done
    exit 0
}

case "$action" in
    hold)
        # A foreground WSL command owns this session while Windows tests run.
        # Docker's systemd service alone does not keep the distribution alive.
        touch "$out/holder.ready"
        deadline=$(($(date +%s) + 1800))
        while ! test -f "$out/holder.stop"; do
            test "$(date +%s)" -lt "$deadline" || { echo 'WSL session lifetime exceeded' >&2; exit 1; }
            sleep 1
        done
        exit 0
        ;;
    stop)
        # Cancellation may arrive while preflight is still pulling the image.
        # Prevent that foreground start from launching a controller later.
        touch "$out/provider.stop"
        if ! read_provider; then
            test ! -f "$out/provider.cleanup.error" || { echo 'fixture controller cleanup failed; output retained' >&2; exit 1; }
            # Bootstrap may have failed before the controller was launched.
            exit 0
        fi
        deadline=$(($(date +%s) + 120))
        while ! test -f "$out/provider.stopped"; do
            test "$(date +%s)" -lt "$deadline" || { echo 'fixture controller cleanup timed out' >&2; exit 1; }
            if ! kill -0 "$provider_pid" 2>/dev/null; then
                # The controller may publish its final marker and exit between
                # the loop condition and this process check.
                test ! -f "$out/provider.stopped" || break
                if test -f "$out/provider.unstarted"; then
                    # It recorded that it exited before acquiring any fixture
                    # resource (cause in provider.error): nothing to clean up.
                    test ! -f "$out/provider.cleanup.error" || { echo 'fixture controller cleanup failed; output retained' >&2; exit 1; }
                    echo 'fixture controller exited before acquiring fixture resources' >&2
                    exit 0
                fi
                echo 'fixture controller exited without confirming cleanup' >&2
                exit 1
            fi
            sleep 1
        done
        test ! -f "$out/provider.cleanup.error" || { echo 'fixture controller cleanup failed; output retained' >&2; exit 1; }
        exit 0
        ;;
    diagnostics)
        request provider.diagnostics provider.diagnostics.done 45 'collecting diagnostics'
        ;;
    finish)
        # The Windows tests passed: the controller takes the steps run takes
        # after its suites (finishSteps, integration/fixture/main.go), whose
        # longest part, the MDS fresh finish, is bounded by 190 s.
        request provider.finish provider.finished 300 'finishing'
        ;;
esac

test "$(id -u)" = 0 || { echo 'start requires root in the disposable WSL distro' >&2; exit 2; }
test -f "$out/relay" || { echo 'Windows driver must build the Linux fixture relay first' >&2; exit 2; }
test -f "$out/fixture-controller" || { echo 'Windows driver must build the Linux fixture controller first' >&2; exit 2; }
test ! -f "$out/provider.pid" || { echo 'fixture output directory has already been used' >&2; exit 2; }
diagnostics=$3
row=$4

missing=
command -v docker > /dev/null 2>&1 || missing="$missing docker.io"
command -v python3 > /dev/null 2>&1 || missing="$missing python3"
if test -n "$missing"; then
    export DEBIAN_FRONTEND=noninteractive
    apt-get update
    # One word per package.
    # shellcheck disable=SC2086
    apt-get install -y --no-install-recommends $missing
fi

# The controller owns the source snapshot, Ceph container and network. Its
# environment is exactly the catalog row's as the native workflow forwards it
# (tools/scenario_plan.py env), independent of inherited settings for other
# test clusters. integration/fixture/windows_wrapper_test.go runs the block
# between the markers for every row of tools/windows_interop.py and passes
# its result through the fixture's real admission.
# >>> fixture environment
for name in $(env | sed -n 's/^\(CEPH_MSGR_[A-Za-z0-9_]*\)=.*/\1/p'); do
    unset "$name"
done
row_environment=$(PYTHONDONTWRITEBYTECODE=1 python3 "$project_root/tools/scenario_plan.py" env "$row") || {
    echo "catalog row $row has no forwarded environment" >&2
    exit 2
}
eval "$row_environment"
# The Windows relay listens on IPv4 loopback and serves host-runtime suites,
# and the image is the one this script pulls and checks below.
test "${CEPH_MSGR_TEST_RUNTIME:-}" = host || { echo "catalog row $row does not use the host runtime" >&2; exit 2; }
test "${CEPH_MSGR_TEST_IP_FAMILY:-}" = 4 || { echo "catalog row $row is not IPv4" >&2; exit 2; }
test "${CEPH_MSGR_TEST_IMAGE:-}" = "$image" || { echo "catalog row $row does not use the pinned image" >&2; exit 2; }
# <<< fixture environment

docker info > /dev/null 2>&1 || service docker start
docker info > /dev/null
docker pull "$image"
test "$(docker image inspect --format '{{.Architecture}}' "$image")" = amd64 || {
    echo 'Windows fixture requires the pinned amd64 Ceph image' >&2
    exit 1
}

mkdir -p "$diagnostics"
chmod +x "$out/relay" "$out/fixture-controller"
test ! -f "$out/provider.stop" || exit 0
printf '%s\n' "$$" > "$out/provider.pid"
# Python owns this foreground WSL process until controller cleanup completes.
exec "$out/fixture-controller" serve -project "$project_root" -output "$out" -diagnostics "$diagnostics"
