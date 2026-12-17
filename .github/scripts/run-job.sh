#!/usr/bin/env bash
# Run a bundle job, treating the Databricks Free Edition run block as a warning at first.
#
# Free Edition refuses every new job run ("Triggering new runs for organization ... is
# currently disabled temporarily", FEATURE_DISABLED) once no human has used the workspace
# for about 4-6 days; it lifts shortly after the owner logs in (ADR-015). The landed files
# are ingested by the first run after that.
#
# - Blocked, and the job last succeeded less than BLOCK_FAIL_AFTER_DAYS ago: warning, exit 0.
# - Blocked for longer: fail, so the owner gets an email telling them to log in.
# - Any other failure fails the step.
#
# Usage: run-job.sh <target> <job_key>
set -uo pipefail

target="$1"
job="$2"
fail_after_days="${BLOCK_FAIL_AFTER_DAYS:-2}"
summary="${GITHUB_STEP_SUMMARY:-/dev/null}"
log="$(mktemp)"

databricks bundle run -t "$target" "$job" 2>&1 | tee "$log"
status=${PIPESTATUS[0]}

if [[ $status -eq 0 ]] || ! grep -q "Triggering new runs for organization .* is currently disabled temporarily" "$log"; then
  exit "$status"
fi

# Blocked: how long since the job last succeeded?
job_id="$(databricks bundle summary -t "$target" -o json \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["resources"]["jobs"][sys.argv[1]]["id"])' "$job")"
days_since_success="$(databricks jobs list-runs --job-id "$job_id" --completed-only --limit 25 -o json \
  | python3 -c '
import json, sys, time
runs = json.load(sys.stdin)
runs = runs if isinstance(runs, list) else runs.get("runs", [])
ok = [r["start_time"] for r in runs if r.get("state", {}).get("result_state") == "SUCCESS"]
print(int((time.time() * 1000 - max(ok)) // 86_400_000) if ok else 999)
')"

action="Log in to the Databricks workspace (any page) to lift it; see docs/05-operations.md."
if (( days_since_success >= fail_after_days )); then
  msg="Databricks has refused job runs for ${days_since_success} days (last success of $job in $target). $action"
  echo "::error title=Databricks job runs blocked::$msg"
  { echo "### :x: $job ($target) blocked for ${days_since_success} days"; echo "$msg"; } >> "$summary"
  exit 1
fi

msg="Databricks refused the run of $job in $target (inactivity block). $action Landed files will be ingested by the next run."
echo "::warning title=Databricks job runs blocked::$msg"
{ echo "### :warning: $job ($target) not run"; echo "$msg"; } >> "$summary"
exit 0
