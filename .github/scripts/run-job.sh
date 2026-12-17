#!/usr/bin/env bash
# Run a bundle job, treating the Databricks Free Edition run block as a warning.
#
# Free Edition refuses every new job run ("Triggering new runs for organization ... is
# currently disabled temporarily", FEATURE_DISABLED) after a few days without human
# activity in the workspace. That is a limit of the free lab, not a pipeline failure
# (ADR-016): extraction keeps landing files, and the first run that Databricks accepts
# ingests all of them. Any other failure fails the step.
#
# Usage: run-job.sh <target> <job_key>
set -uo pipefail

target="$1"
job="$2"
summary="${GITHUB_STEP_SUMMARY:-/dev/null}"
log="$(mktemp)"

databricks bundle run -t "$target" "$job" 2>&1 | tee "$log"
status=${PIPESTATUS[0]}

if [[ $status -eq 0 ]] || ! grep -q "Triggering new runs for organization .* is currently disabled temporarily" "$log"; then
  exit "$status"
fi

msg="Databricks Free Edition refused the run of $job in $target (inactivity block, ADR-016). Landed files will be ingested by the next accepted run."
echo "::warning title=Databricks job runs blocked::$msg"
{ echo "### :warning: $job ($target) not run"; echo "$msg"; } >> "$summary"
exit 0
