#!/usr/bin/env bash
# Runs a whole Raft cluster in the background. The nodes are the lines of cluster.conf
# (name host gRPC-port HTTP-port). Every node writes its output to logs/<name>.log.
# The dashboard is on the HTTP port of any node.
# Every command returns to bash, except start and logs, which stay and show the logs.
#
#   ./cluster.sh start              build, start every node of cluster.conf and follow their logs
#                                   (Ctrl+C stops following; the nodes keep running)
#   ./cluster.sh start <name>       start one node again, e.g. after a crash
#   ./cluster.sh stop [name]        stop one node, or every node (a normal stop, not a crash)
#   ./cluster.sh crash <name>       kill one node at once (kill -9), like CRASH in the dashboard
#   ./cluster.sh status             which nodes run
#   ./cluster.sh cmd <name> COMMAND as if typed in the node's terminal, e.g. cmd tripoli STATUS:
#                                   prints the answer of the node and returns
#   ./cluster.sh logs [name]        follow the logs of one node, or of all (Ctrl+C stops following)
#   ./cluster.sh clean              stop every node and delete data/ and logs/: a brand new cluster
#   ./cluster.sh build              only compile (mvn compile and the classpath file), start nothing
#
# Extra settings:
#   CONF=cluster7.conf ./cluster.sh start                 another cluster file
#   RAFT_OPTS="-Draft.heartbeat=100 -Draft.prevote=false" ./cluster.sh start
#   JAVA_OPTS="-Xmx384m -XX:+UseSerialGC" ./cluster.sh start
set -euo pipefail
cd "$(dirname "$0")"
 
CONF=${CONF:-cluster.conf}
STATE=.cluster                                  # pids, stdin pipes and the classpath
JAVA_OPTS=${JAVA_OPTS:-"-Xmx256m -XX:+UseSerialGC"}
RAFT_OPTS=${RAFT_OPTS:-"-Draft.heartbeat=100"}
SEP=":"; case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) SEP=";" ;; esac   # classpath separator on Windows
[ -f "$CONF" ] || { echo "no $CONF here: one line per node, name host grpcPort httpPort"; exit 1; }
mkdir -p "$STATE" logs
 
# cluster.conf without comments and blank lines; the nodes themselves check it properly
members() { sed 's/#.*//' "$CONF" | tr -d '\r' | awk 'NF == 4'; }   # tr: a file saved on Windows
names()   { members | awk '{ print $1 }'; }
known()   { names | grep -qx -- "$1"; }
url_of()  { members | awk -v n="$1" '$1 == n { print "http://" $2 ":" $4 }'; }
 
pid_of()  { cat "$STATE/$1.pid" 2>/dev/null || true; }
running() { local p; p=$(pid_of "$1"); [ -n "$p" ] && kill -0 "$p" 2>/dev/null; }
 
usage() { awk 'NR > 1 && !/^#/ { exit } NR > 1 { sub(/^# ?/, ""); print }' "$0"; exit 1; }   # the comment block at the top
 
build() {
  echo "building..."
  mvn -q compile
  # the jars the nodes need, written once to a file: the nodes then start with plain `java`, without Maven
  mvn -q dependency:build-classpath -Dmdep.outputFile="$STATE/cp.txt" >/dev/null
}
 
start_node() {
  local name=$1 in log launch=""
  known "$name" || { echo "$name is not in $CONF: $(names | tr '\n' ' ')"; return 1; }
  if running "$name"; then echo "$name already runs (pid $(pid_of "$name"))"; return 0; fi
  # stdin is a named pipe, opened for reading AND writing: the node never sees end-of-file,
  # and we can write a command into it, as if it was typed in the node's own terminal
  in="$STATE/$name.in"
  [ -p "$in" ] || mkfifo "$in" 2>/dev/null || in=/dev/null      # no mkfifo (Windows): no commands
  log="logs/$name.log"
  echo "===== $(date '+%F %T') start $name =====" >> "$log"
  # setsid: the node (and its tee) get their own session, so a Ctrl+C here does not kill them;
  # we stop them ourselves, in the right way
  command -v setsid >/dev/null && launch=setsid
  # `exec java`: the pid we keep is the pid of java itself, not of a shell.
  # The output goes only to the log: start and logs show it with tail.
  # shellcheck disable=SC2086   # JAVA_OPTS and RAFT_OPTS hold several options
  $launch bash -c 'log=$1; shift; exec "$@" >> "$log" 2>&1' _ "$log" \
       java $JAVA_OPTS -cp "target/classes$SEP$(cat "$STATE/cp.txt")" \
       -Draft.config="$CONF" -Draft.color=false $RAFT_OPTS \
       gr.uop.ds.raft.Raft "$name" 0<> "$in" &
  echo $! > "$STATE/$name.pid"
  echo "$name started (pid $!), log: $log"
}
 
stop_node() {
  local name=$1 p
  p=$(pid_of "$name")
  if running "$name"; then
    kill "$p"
    for _ in $(seq 25); do running "$name" || break; sleep 0.2; done   # give it up to 5 s to shut down
    echo "$name stopped"
  fi
  rm -f "$STATE/$name.pid"
}
 
stop_all() { local name; for name in $(names); do stop_node "$name"; done; }

crash_node() {   # kill -9: no shutdown at all, like CRASH (Runtime.halt) in the dashboard
  local name=$1
  running "$name" || { echo "$name does not run"; return 0; }
  kill -9 "$(pid_of "$name")"
  rm -f "$STATE/$name.pid"
  echo "$name crashed"
}
 
status() {
  local name
  for name in $(names); do
    if running "$name"; then printf '%-12s up    pid %-7s %s\n' "$name" "$(pid_of "$name")" "$(url_of "$name")"
    else printf '%-12s down\n' "$name"; fi
  done
}
 
send() {   # send <name> <command...>: as if typed in that node's terminal
  local name=$1; shift
  running "$name" || { echo "$name does not run"; return 1; }
  [ -p "$STATE/$name.in" ] || { echo "no command pipe for $name (mkfifo missing)"; return 1; }
  echo "$*" > "$STATE/$name.in"
}
 
# The answer of a command: the new lines of the log that are not events (an event starts with
# the time, e.g. "10:35:18.022 ["). We wait until the answer stops growing for 0.6 s,
# or the node stops: at most 5 s, or 120 s for BENCH, which answers only at the end.
EVENT='^[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3} '
answer() {
  local name=$1 from=$2 cmd=$3 limit=25 printed=0 quiet=0 got
  case "${cmd^^}" in BENCH*) limit=600 ;; esac
  for _ in $(seq "$limit"); do
    sleep 0.2
    got=$(tail -n +"$from" "logs/$name.log" | grep -Ev "$EVENT" | tail -n +$((printed + 1)) || true)
    if [ -n "$got" ]; then
      printf '%s\n' "$got"
      printed=$((printed + $(printf '%s\n' "$got" | wc -l)))
      quiet=0
    elif ! running "$name"; then
      echo "$name stopped"; return 0
    elif [ "$printed" -gt 0 ]; then
      quiet=$((quiet + 1))
      [ "$quiet" -ge 3 ] && return 0
    fi
  done
  [ "$printed" -gt 0 ] || echo "(no answer yet: ./cluster.sh logs $name)"
}

wait_up() {   # until every node answers on its HTTP port; at most ~40 s
  local n up name
  n=$(names | wc -l)
  for _ in $(seq 80); do
    up=0
    for name in $(names); do
      curl -sf "$(url_of "$name")/status" >/dev/null 2>&1 && up=$((up + 1))
    done
    if [ "$up" -eq "$n" ]; then
      echo "all $n nodes answer: $(url_of "$(names | head -1)")/dashboard.html"; return
    fi
    sleep 0.5
  done
  echo "not every node answers yet: type status, or look in logs/"
}
 
case "${1:-}" in
  start)
    if [ -n "${2:-}" ]; then                     # start <name>: one node, then back to bash
      [ -f "$STATE/cp.txt" ] || build
      start_node "$2"
      exit
    fi
    build
    # follow every log from now on, BEFORE the nodes start, so we miss none of their first lines
    for name in $(names); do touch "logs/$name.log"; done
    # shellcheck disable=SC2046   # one argument per log file
    tail -q -n 0 -F $(names | sed 's|.*|logs/&.log|') &
    follow=$!
    trap 'kill "$follow" 2>/dev/null; echo; echo "stopped following: the nodes keep running (./cluster.sh stop)"; exit 0' INT TERM
    for name in $(names); do start_node "$name"; sleep 0.3; done
    wait_up
    echo "following the logs: Ctrl+C stops following, the nodes keep running"
    wait "$follow" ;;
  start-node)                                    # the old name of "start <name>"
    [ -n "${2:-}" ] || usage
    [ -f "$STATE/cp.txt" ] || build
    start_node "$2" ;;
  stop)
    if [ -n "${2:-}" ]; then stop_node "$2"; else stop_all; fi ;;
  crash)
    [ -n "${2:-}" ] || usage
    crash_node "$2" ;;
  status)
    status ;;
  cmd)
    [ $# -ge 3 ] || usage
    name=$2; shift 2
    known "$name" || { echo "$name is not in $CONF: $(names | tr '\n' ' ')"; exit 1; }
    running "$name" || { echo "$name does not run"; exit 1; }
    from=$(( $(wc -l < "logs/$name.log") + 1 ))
    send "$name" "$*"
    answer "$name" "$from" "$*" ;;
  logs)
    if [ -n "${2:-}" ]; then tail -n 30 -f "logs/$2.log"; else tail -q -n 5 -f logs/*.log; fi ;;
  clean)
    stop_all
    rm -rf data logs "$STATE"
    echo "deleted data/ and logs/: the next start is a brand new cluster" ;;
  build)
    build
    echo "build OK" ;;
  *) usage ;;
esac
 
