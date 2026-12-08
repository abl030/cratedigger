#!/usr/bin/env bash
# Daily nixpkgs-unstable compatibility gate for issue #498.
#
# This script owns repository semantics only: clone current main, update the
# lock, run every candidate gate, and push one lock-only commit when green.
# The caller owns scheduling, persistent state, and failure notification.
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
# shellcheck source=scripts/daily_resource_monitor.sh
source "$script_dir/daily_resource_monitor.sh"

work_root=""

finalize() {
    local command_status="$?"
    local resource_status=0
    trap - EXIT INT TERM
    set +e
    # A signal may interrupt a phase transition while the parent owns the
    # sample lock. Release that descriptor before the cleanup transition so
    # the EXIT path cannot deadlock itself.
    _daily_resource_unlock
    if [[ "${_CRATEDIGGER_RESOURCE_STARTED:-0}" == 1 ]]; then
        daily_resource_monitor_set_phase cleanup
    fi
    if [[ -n "$work_root" && -d "$work_root" ]]; then
        rm -rf -- "$work_root"
    fi
    daily_resource_monitor_finish
    resource_status=$?
    # The resource receipt's validity is independent of the gate's own
    # pass/fail (issue #1214 gap 4): an invalid receipt used to be silently
    # absorbed into whatever exit code the candidate gates already produced,
    # so the one run that most needed its telemetry called out was
    # indistinguishable from an ordinary gate failure. daily_resource_
    # monitor_finish returns non-zero exactly when status=invalid --
    # binary, not a quantified "degraded" (that status was cut in the
    # issue #1214 round-6 strip-back: any failed write now makes the
    # whole receipt invalid, never a partial pass) -- so this stderr
    # call-out and exit-code promotion fire whenever the receipt is
    # non-clean, including on the INT/TERM signal exits. Only PROMOTING
    # it into the process's own exit code is unchanged from before: that
    # still happens only when the gates were otherwise green
    # (command_status == 0), so a signal exit's exact code (130/143
    # below), which is contractual, is never overwritten.
    if ((resource_status != 0)); then
        echo "daily unstable gate: resource receipt invalid" \
            "(command exit $command_status)" >&2
        if ((command_status == 0)); then
            command_status=$resource_status
        fi
    fi
    exit "$command_status"
}

trap finalize EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

repository="${CRATEDIGGER_UPDATE_REPOSITORY:-https://github.com/abl030/cratedigger.git}"
branch="${CRATEDIGGER_UPDATE_BRANCH:-main}"
state_dir="${CRATEDIGGER_AUTOMATION_STATE_DIR:?CRATEDIGGER_AUTOMATION_STATE_DIR is required}"
mirror_url="${CRATEDIGGER_MIRROR_URL:?CRATEDIGGER_MIRROR_URL is required}"

mkdir -p "$state_dir"
exec 9>"$state_dir/flake-update.lock"
flock 9

world_database="$state_dir/hypothesis/world-model"
mirror_database="$state_dir/hypothesis/mirror-world"
fuzz_database="$state_dir/hypothesis/fuzz"
fuzz_output_dir="$state_dir/fuzz-failures"
overnight_fuzz_max_examples=20000

mkdir -p \
    "$world_database" \
    "$mirror_database" \
    "$fuzz_database" \
    "$fuzz_output_dir"

if ! daily_resource_monitor_start; then
    exit 1
fi

daily_resource_monitor_set_phase checkout_setup
work_root=$(mktemp -d "${TMPDIR:-/tmp}/cratedigger-daily-update.XXXXXX")
checkout="$work_root/repo"

daily_resource_monitor_set_phase clone
echo "daily unstable gate: cloning $repository branch $branch"
if ! git clone --quiet --branch "$branch" --single-branch "$repository" "$checkout"; then
    echo "daily unstable gate: clone failed" >&2
    exit 1
fi
cd "$checkout"

# No unattended test may inherit authority to connect to an ambient database.
# The world wrappers repeat this guard, but the normal suite must be protected
# too because its conftest accepts TEST_DB_DSN for explicit developer use.
unset TEST_DB_DSN
# The fixed-order suite must be fixed-order whatever the caller's environment
# carries: scripts/run_python_tests.py honours CRATEDIGGER_SHUFFLE_SEED wherever
# it finds it, and the shuffled stage below exports one to every child, this
# script's own test suite included (issue #1322). Only that stage mints a seed.
unset CRATEDIGGER_SHUFFLE_SEED

daily_resource_monitor_set_phase flake_update
echo "daily unstable gate: updating flake.lock"
if ! nix flake update nixpkgs; then
    echo "daily unstable gate: flake update failed" >&2
    exit 1
fi

declare -a stage_names=()
declare -a stage_statuses=()

# Issue #1461: every suite stage writes its evidence bundle (each phase's
# complete log, tracebacks included) under $XDG_RUNTIME_DIR, which on the
# deployed unit is its RuntimeDirectory, and systemd deletes that the moment
# the unit stops. The journal keeps only the failing test IDs, so a red night
# that did not reproduce left nothing to diagnose. On any candidate failure
# the bundles this run created are copied under the persistent state
# directory, newest $preserved_bundle_runs runs kept.
preserved_bundle_root="$state_dir/failed-check-bundles"
preserved_bundle_runs=14
bundle_marker="$work_root/stages-started"
: > "$bundle_marker"

# Issue #1487: every listing below lands in a file under $work_root with its
# exit status checked, never in a process substitution. A process
# substitution's status is discarded, so on the night the unit's PATH lacked
# findutils, `find` printed "command not found", the loop read zero bundles,
# and this function returned 0 with nothing preserved.
preserve_check_bundles() {
    local runtime="${XDG_RUNTIME_DIR:-}" destination bundle i
    local listing="$work_root/preserve-listing"
    local -a bundles=() runs=()
    if [[ -z "$runtime" || ! -d "$runtime" ]]; then
        return 0
    fi
    if ! find "$runtime" -mindepth 1 -maxdepth 1 -type d \
        -name 'cratedigger-checks.*' -newer "$bundle_marker" -print0 \
        > "$listing"; then
        echo "daily unstable gate: could not list check bundles in $runtime" >&2
        return 1
    fi
    while IFS= read -r -d '' bundle; do
        bundles+=("$bundle")
    done < "$listing"
    if ((${#bundles[@]} == 0)); then
        return 0
    fi
    destination="$preserved_bundle_root/$(date -u +%Y%m%dT%H%M%SZ)"
    mkdir -p -- "$destination" || return 1
    cp -a -- "${bundles[@]}" "$destination/" || return 1
    echo "daily unstable gate: check bundles preserved in $destination"
    if ! find "$preserved_bundle_root" -mindepth 1 -maxdepth 1 -type d \
        -printf '%f\n' > "$listing"; then
        echo "daily unstable gate: could not list preserved runs for pruning" >&2
        return 1
    fi
    if ! sort -o "$listing" -- "$listing"; then
        return 1
    fi
    mapfile -t runs < "$listing"
    for ((i = 0; i < ${#runs[@]} - preserved_bundle_runs; i++)); do
        rm -rf -- "${preserved_bundle_root:?}/${runs[$i]}"
    done
}

run_stage() {
    local phase="$1"
    local name="$2"
    shift 2
    local status

    daily_resource_monitor_set_phase "$phase"
    echo ""
    echo "=== $name ==="
    if "$@"; then
        status=0
    else
        status=$?
    fi
    stage_names+=("$name")
    stage_statuses+=("$status")
    daily_resource_monitor_set_phase runner_overhead
}

daily_resource_monitor_set_phase runner_overhead
run_stage deterministic_suite "deterministic full suite" \
    env CRATEDIGGER_SUITE_OWNS_HEADROOM=1 \
    nix-shell --run "bash scripts/run_tests.sh"
# Issue #1322: the same suite in a seeded random test order, with Hypothesis
# still on its derandomized profile, so order is the only variable this stage
# moves. A red here beside a green fixed-order stage is a test-isolation
# defect, never a production finding. The seed is the replay handle;
# scripts/run_python_tests.py prints it under every failure block.
shuffle_seed=$(( (RANDOM << 15) | RANDOM ))
echo "daily unstable gate: shuffled-order suite seed ${shuffle_seed}"
run_stage shuffled_suite "shuffled-order deterministic suite (seed ${shuffle_seed})" \
    env CRATEDIGGER_SUITE_OWNS_HEADROOM=1 \
        CRATEDIGGER_SHUFFLE_SEED="${shuffle_seed}" \
    nix-shell --run "bash scripts/run_tests.sh"
run_stage stable_nix "stable Nix and Beets-release checks" \
    nix build .#checks.x86_64-linux.beetsStableCandidate --print-build-logs
run_stage world_model "world-model burst" \
    env CRATEDIGGER_WORLD_DATABASE="$world_database" \
    nix-shell --run "bash scripts/world_model_burst.sh"
run_stage generated_fuzz "generated fuzz burst" \
    env HYPOTHESIS_STORAGE_DIRECTORY="$fuzz_database" \
        CRATEDIGGER_FUZZ_OUTPUT_DIR="$fuzz_output_dir" \
        CRATEDIGGER_FUZZ_MAX_EXAMPLES="$overnight_fuzz_max_examples" \
    nix-shell --run "bash scripts/fuzz_burst.sh"
run_stage mirror_harness "mirror-harness smoke" \
    env CRATEDIGGER_WORLD_DATABASE="$mirror_database" \
        CRATEDIGGER_WORLD_ENGINE="mirror-harness" \
        CRATEDIGGER_WORLD_MIRROR_URL="$mirror_url" \
        CRATEDIGGER_WORLD_EXAMPLES="2" \
        CRATEDIGGER_WORLD_STEPS="5" \
    nix-shell --run "bash scripts/world_model_burst.sh"

daily_resource_monitor_set_phase candidate_summary
echo ""
echo "=== daily candidate summary ==="
candidate_failed=0
for ((i = 0; i < ${#stage_names[@]}; i++)); do
    if [[ "${stage_statuses[$i]}" -eq 0 ]]; then
        echo "PASS ${stage_names[$i]}"
    else
        echo "FAIL ${stage_names[$i]} (exit ${stage_statuses[$i]})"
        candidate_failed=1
    fi
done

if [[ "$candidate_failed" -ne 0 ]]; then
    if ! preserve_check_bundles; then
        echo "daily unstable gate: could not preserve check bundles" >&2
    fi
    echo "daily unstable gate: candidate failed; flake.lock was not committed" >&2
    exit 1
fi

daily_resource_monitor_set_phase lock_publish
echo "ALL CANDIDATE GATES GREEN"
if git diff --quiet -- flake.lock; then
    echo "daily unstable gate: flake.lock already current"
    exit 0
fi

if ! git commit --only \
    -m "chore(nix): refresh unstable lock" \
    -m "Refs #498" \
    -- flake.lock; then
    echo "daily unstable gate: lock commit failed" >&2
    exit 1
fi
# Same rebase as the tip canary, and this runner needs it more: its window
# between clone and push is the whole candidate gate, tens of minutes.
if ! git pull --rebase origin "$branch"; then
    echo "daily unstable gate: lock rebase failed; verify the remote branch state" >&2
    exit 1
fi
if ! git push origin "HEAD:refs/heads/$branch"; then
    echo "daily unstable gate: push failed; verify the remote branch state" >&2
    exit 1
fi

echo "daily unstable gate: pushed updated flake.lock"
