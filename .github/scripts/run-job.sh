#!/usr/bin/env bash
# Run a bundle job, but treat the Databricks org-level block on new runs as a warning.
# Free Edition sometimes refuses every new run for days ("Triggering new runs for
# organization ... is currently disabled temporarily"). Nothing in this repo can fix it,
# and the landed files are ingested by the first run after the block lifts.
# Any other failure still fails the step.
# Usage: run-job.sh <target> <job_key>
set -uo pipefail

target="$1"
job="$2"
log="$(mktemp)"

databricks bundle run -t "$target" "$job" 2>&1 | tee "$log"
status=${PIPESTATUS[0]}

if [[ $status -ne 0 ]] && grep -q "Triggering new runs for organization .* is currently disabled temporarily" "$log"; then
  msg="Databricks is refusing new job runs (org-level block, see docs/05-operations.md). Landed files will be ingested by the next run after it lifts."
  echo "::warning title=Databricks job runs blocked::$msg"
  echo "### :warning: $job ($target) not run" >> "${GITHUB_STEP_SUMMARY:-/dev/null}"
  echo "$msg" >> "${GITHUB_STEP_SUMMARY:-/dev/null}"
  exit 0
fi

exit "$status"
