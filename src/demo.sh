#!/usr/bin/env bash
# Scripted GFS demo.
#
# Usage (from anywhere):   scripts/demo.sh            # macOS: one Terminal window per server
#                          scripts/demo.sh --no-windows   # everything in this terminal + log files
#
# Every server and client writes to demo_logs/<name>.log. On macOS each log is
# shown live in its own Terminal window (tail -f): 7 windows in total -
# master, cs-9001..cs-9004, client-A and client-B.
# This terminal is the control terminal: it only shows what the next scene is
# and pauses so you can explain it. Press Enter to go on, Ctrl+C to stop.
# With --no-windows everything is printed here instead, each line prefixed.

set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/gfs"
LOG="$ROOT/demo_logs"
MASTER_PORT=9000
CS_PORTS="9001 9002 9003 9004 9005"
LEASE_SEC=6
LEASE="${LEASE_SEC}s"
FILE=/demo/log

WINDOWS=1
if [ "${1:-}" = "--no-windows" ] || [ "$(uname)" != "Darwin" ]; then
  WINDOWS=0
fi

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

banner() { printf '\n\033[1;36m==== %s ====\033[0m\n' "$1"; }
say()    { printf '\033[1;33m%s\033[0m\n' "$1"; }
# pause <scene>: wait for Enter, then mark the start of the scene in both client windows
pause() {
  printf '\n\033[1;32m▶ Next: %s\033[0m' "$1"; read -r _
  for c in A B; do
    [ -f "$LOG/client-$c.log" ] && printf '\n==== %s ====\n' "$1" >> "$LOG/client-$c.log"
  done
}

# window <name>: open a Terminal window that shows demo_logs/<name>.log live
window() {
  if [ "$WINDOWS" = 1 ]; then
    osascript -e "tell application \"Terminal\" to do script \"clear; echo '=== $1 ==='; tail -n +1 -f '$LOG/$1.log'\"" > /dev/null
  fi
}

# start <name> <args...>: run ./gfs in the background, log to demo_logs/<name>.log
start() {
  local name=$1; shift
  : > "$LOG/$name.log"
  "$BIN" "$@" >> "$LOG/$name.log" 2>&1 &
  echo $! > "$LOG/$name.pid"
  window "$name"
}

pid_of() { cat "$LOG/$1.pid"; }

# client <name>: run a client whose commands come from stdin. Its output goes to
# the client-<name> window (or, with --no-windows, to this terminal).
client() {
  if [ "$WINDOWS" = 1 ]; then
    "$BIN" -role client -name "$1" -master "localhost:$MASTER_PORT" -debug >> "$LOG/client-$1.log" 2>&1
  else
    "$BIN" -role client -name "$1" -master "localhost:$MASTER_PORT" -debug 2>&1 \
      | sed "s/^/[$1] /" | tee -a "$LOG/client-$1.log"
  fi
}

# primary_port: port of the most recent primary the master granted a lease to
primary_port() {
  grep -a 'grant lease' "$LOG/master.log" | grep -o 'primary=[^ ]*' | tail -1 | sed 's/.*://'
}

# dump: ask every live server to print its state into its own log/window
dump() {
  for f in "$LOG"/*.pid; do
    kill -USR1 "$(cat "$f")" 2> /dev/null
  done
  sleep 0.3
  if [ "$WINDOWS" = 0 ]; then
    for port in $CS_PORTS; do
      say "--- cs-$port ---"
      if [ ! -f "$LOG/cs-$port.pid" ]; then echo "(stopped)"; continue; fi
      # print only the most recent dump
      awk '/---- [0-9]+ chunks/ {buf=""} {buf = buf $0 "\n"} END {printf "%s", buf}' "$LOG/cs-$port.log" | grep -a 'chunk'
    done
  fi
}

cleanup() {
  for f in "$LOG"/*.pid; do
    [ -f "$f" ] || continue
    kill -CONT "$(cat "$f")" 2> /dev/null
    kill "$(cat "$f")" 2> /dev/null
    rm -f "$f"
  done
}
trap cleanup EXIT

# ---------------------------------------------------------------------------
# Build and start the cluster
# ---------------------------------------------------------------------------

banner "Build"
# where we generate the execuatble ./gfs
(cd "$ROOT/src" && go build -o "$BIN" .) || { echo "build failed"; exit 1; }
mkdir -p "$LOG"
rm -f "$LOG"/*.log

banner "Start master and 4 chunkservers (lease $LEASE)"
start master -role master -port "$MASTER_PORT" -lease "$LEASE" -debug
sleep 0.5
for port in $CS_PORTS; do
  start "cs-$port" -role chunkserver -port "$port" -master "localhost:$MASTER_PORT" -lease "$LEASE" -debug
done
sleep 1
for c in A B; do
  : > "$LOG/client-$c.log"
  window "client-$c"
done
say "Cluster is up. Logs are in $LOG"

# ---------------------------------------------------------------------------
# Scene 1: create, append, read
# ---------------------------------------------------------------------------

pause "Scene 1 - create a file, append one record, read it back"
client A <<EOF
create $FILE
open $FILE
append $FILE hello from A
read $FILE 0 100
EOF
# show concurrent read here
client B <<EOF 
open $FILE
read $FILE 0 100
close $FILE
read $FILE 0 100
EOF
say "Master allocated a chunk on 3 chunkservers and granted a lease; one of them printed PRIMARY."
dump

# ---------------------------------------------------------------------------
# Scene 2: concurrent appends
# ---------------------------------------------------------------------------

pause "Scene 2 - clients A and B append 15 records each at the same time"
client A <<EOF &
open $FILE
spam $FILE 15
EOF
JOB_A=$!
client B <<EOF &
open $FILE
spam $FILE 15
EOF
JOB_B=$!
wait $JOB_A $JOB_B   # wait only for the two clients, not the servers
client B <<EOF
open $FILE
cat $FILE
EOF
say "A and B records are interleaved but none is split; now compare the three replicas:"
dump

# ---------------------------------------------------------------------------
# Scene 3: padding and a new chunk
# ---------------------------------------------------------------------------

pause "Scene 3 - two 6000-byte records: the second does not fit, the primary pads the chunk"
client A <<EOF
open $FILE
big $FILE 6000
big $FILE 6000
# visualizing the padding by showing the end of the last chunk and the start of the next chunk
read $FILE 9960 80
EOF
say "The read crosses the chunk boundary: padding (\\x00) at the end of chunk 0, then the record in chunk 1."
dump

# ---------------------------------------------------------------------------
# Scene 4: primary crash while a client keeps appending
# ---------------------------------------------------------------------------

pause "Scene 4 - client A keeps appending; we kill the primary of the current chunk"
P=$(primary_port)
{
  echo "open $FILE"
  for i in $(seq 1 30); do
    echo "append $FILE during-crash-$i"
    echo "sleep 500"
  done
} | client A &
APPENDER=$!
sleep 2
say ">>> killing primary cs-$P (pid $(pid_of cs-$P))"
kill "$(pid_of cs-$P)"
rm -f "$LOG/cs-$P.pid"
wait $APPENDER
say "Appends got ErrRetry until the old lease expired (~$LEASE), then a new primary took over."
say "The new primary keeps renewing its lease while appends continue, so re-replication waits"
say "until the lease runs out ($((2 * LEASE_SEC + 2))s) ..."
sleep $((2 * LEASE_SEC + 2))
say "The master re-replicated the chunk to the spare chunkserver:"
dump

# ---------------------------------------------------------------------------
# Scene 5: garbage collection through heartbeats
# ---------------------------------------------------------------------------

pause "Scene 5 - garbage collection: create a temporary file and look where its chunk is"
client A <<EOF
create /demo/tmp
open /demo/tmp
append /demo/tmp this file will be deleted
EOF
say "/demo/tmp got a new chunk; every chunkserver that holds it lists it now:"
dump

pause "Scene 5 (cont.) - delete /demo/tmp: the chunkservers drop its chunk on the next heartbeat"
client A <<EOF
delete /demo/tmp
EOF
sleep 0.5
say "The master forgot the chunk; in its next heartbeat reply it told each chunkserver to delete it."
say "/demo/log is untouched:"
dump

# ---------------------------------------------------------------------------
# Scene 6: concurrent reads
# ---------------------------------------------------------------------------

pause "Scene 6 - clients A and B read the whole file at the same time"
# also show concurrent read
client A <<EOF &
open $FILE
cat $FILE
EOF
READ_A=$!
client B <<EOF &
open $FILE
cat $FILE
EOF
READ_B=$!
wait $READ_A $READ_B   # wait only for the two clients, not the servers
say "Compare the client-A and client-B windows: both read the same content."