#!/usr/bin/env bash
# On the core: profile the harness during the pod phase of the next
# karavel stage. Arm it before `gcp.sh run-karavel`, it waits for a stage
# started after it was armed, then for "nodes Ready after" in that stage's
# harness.log, and records $1 seconds (default 15) of the process with
# call graphs. Output: /tmp/perf-sym.txt (symbols), /tmp/perf-comm.txt
# (threads). Needs perf (linux-tools-$(uname -r), present on the GCP image).
set -u
secs=${1:-15}
armed=$(date +%s)
while :; do
  p=$(ls -t ~/results/karavel-*.pid 2>/dev/null | head -1)
  [ -n "$p" ] && [ "$(stat -c %Y "$p")" -ge "$armed" ] && break
  sleep 1
done
d=${p%.pid}
until grep -q 'nodes Ready after' "$d/harness.log" 2>/dev/null; do sleep 0.5; done
pid=$(pgrep -x karavel-bench | head -1)
echo "profiling pid $pid for ${secs}s from $(date -u +%T)"
sudo perf record -F 499 -g -p "$pid" -o /tmp/perf.data -- sleep "$secs" 2>&1 | tail -1
sudo chown "$USER" /tmp/perf.data
perf report -i /tmp/perf.data --no-children --sort sym --stdio 2>/dev/null | grep -E '^\s+[0-9]+\.[0-9]+%' | head -40 > /tmp/perf-sym.txt
perf report -i /tmp/perf.data --no-children --sort comm --stdio 2>/dev/null | grep -E '^\s+[0-9]+\.[0-9]+%' | head -15 > /tmp/perf-comm.txt
echo PERF-DONE
