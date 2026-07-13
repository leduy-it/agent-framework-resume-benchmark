#!/usr/bin/env bash
# Physics test: SIGKILL inside step 3 (validate), then resume. Count re-executions.
#
# Each step appends its name to <fw>.effects.log BEFORE doing any work, so the
# ledger at the end is a direct count of how many times each step really ran.
cd "$(dirname "$0")/src" || exit 1
PY=../.venv/bin/python

for FW in langgraph llamaindex agno; do
  echo "════════════════════════════════════════════"
  echo "  $FW"
  echo "════════════════════════════════════════════"
  rm -f "$FW".effects.log "$FW".sqlite "$FW".ctx.json "$FW".sqlite-*

  echo "── run 1 (crash inside 'validate') ──"
  CRASH_AT=validate $PY "wf_$FW.py" 2>&1 | grep -E "executing|SIGKILL|DONE|Error" | head -8

  echo "── run 2 (--resume, no crash) ──"
  $PY "wf_$FW.py" --resume 2>&1 | grep -E "executing|DONE|Error" | head -8

  echo "── LEDGER: how many times each step actually ran ──"
  sort "$FW".effects.log | uniq -c | sed 's/^/   /'
  echo
done
