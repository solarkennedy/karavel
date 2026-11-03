#!/usr/bin/env bash
# On the core: profile the harness during the pod phase of the next
# karavel stage. Arm it before `gcp.sh run-karavel`, it waits for a stage
# started after it was armed, then for "nodes Ready after" in that stage's
# harness.log, waits out the heartbeat window, and records $1 seconds
# (default 15) of the process from the start of the pod phase with
# call graphs. Output: /tmp/perf-sym.txt (symbols), /tmp/perf-comm.txt
# (threads), /tmp/perf-children.txt (inclusive, karavel symbols) and
# /tmp/perf-callers.txt (caller trees of the top symbols). Needs perf (linux-tools-$(uname -r), present on the GCP image).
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
# The harness measures heartbeats for HEARTBEAT_SECS after Ready and only
# then creates pods; wait that out (minus a margin) so the window is pods.
hb=$(grep -o 'measuring heartbeats for [0-9]*s' "$d/harness.log" | head -1 | tr -dc 0-9)
sleep $(( ${hb:-60} > 3 ? ${hb:-60} - 3 : 0 ))
pid=$(pgrep -x karavel-bench | head -1)
echo "profiling pid $pid for ${secs}s from $(date -u +%T) (pod phase; heartbeat window ${hb:-60}s)"
# Frame-pointer call graphs: the bundle is built with
# -C force-frame-pointers=yes (see gcp.sh bundle); DWARF unwinding of the
# stripped binary gave one frame per sample on the GCP kernel.
sudo perf record -F 499 -g -p "$pid" -o /tmp/perf.data -- sleep "$secs" 2>&1 | tail -1
sudo chown "$USER" /tmp/perf.data
perf report -i /tmp/perf.data --no-children --sort sym --stdio 2>/dev/null | grep -E '^\s+[0-9]+\.[0-9]+%' | head -40 > /tmp/perf-sym.txt
perf report -i /tmp/perf.data --no-children --sort comm --stdio 2>/dev/null | grep -E '^\s+[0-9]+\.[0-9]+%' | head -15 > /tmp/perf-comm.txt
perf report -i /tmp/perf.data --children --sort sym --stdio 2>/dev/null | grep -E '^\s+[0-9.]+%\s+[0-9.]+%' | grep -E 'karavel_(gateway|core|bench)::' | head -40 > /tmp/perf-children.txt
perf report -i /tmp/perf.data --no-children --sort sym --stdio -g caller,0.5,callee,function,percent --percent-limit 2 2>/dev/null | grep -vE '^$|^#' | head -400 > /tmp/perf-callers.txt
echo PERF-DONE
