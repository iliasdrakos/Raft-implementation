#!/usr/bin/env bash
# Runs a whole Raft cluster from only one terminal, The nodes are the lines of cluster.conf
# (name host gRPC-port HTTP-port). Every node writes its output through `tee`: to this
# terminal AND to logs/<name>.log. The dashboard is on the HTTP port of any node.
#
#   ./cluster.sh start              build, start every node of cluster.conf and stay here:
#                                   you see all the logs, and you can type
#                <name> COMMAND   e.g. "tripoli STATUS", "sparti BENCH 500"
#                start <name>     start a node again, e.g. after a Crash
#                stop <name>      stop one node (a normal stop, not a crash)
#                status           which nodes run
#                quit             stop every node (Ctrl+C and Ctrl+D too)
#
#   From a second terminal(only):
#   ./cluster.sh status | stop [name] | start-node <name> | logs [name] | cmd <name> COMMAND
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
members() { sed 's/#.*//' "$CONF" | awk 'NF == 4'; }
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
  # `exec java`: the pid we keep is the pid of java itself, not of a shell or of tee.
  # `> >(tee ...)`: java writes into tee, and tee writes to the log AND to our terminal.
  # shellcheck disable=SC2086   # JAVA_OPTS and RAFT_OPTS hold several options
  $launch bash -c 'log=$1; shift; exec "$@" > >(exec tee -a "$log") 2>&1' _ "$log" \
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
 
console() {   # the keyboard loop of `start`
  local name rest
  trap 'echo; stop_all; exit 0' INT TERM
  echo "type: <name> COMMAND | start <name> | stop <name> | status | quit"
  while read -r name rest || { stop_all; exit 0; }; do      # Ctrl+D: stop every node
    case "$name" in
      "")     ;;
      quit)   stop_all; exit 0 ;;
      status) status ;;
      start)  if [ -n "$rest" ]; then start_node "$rest" || true; else echo "usage: start <name>"; fi ;;
      stop)   if [ -n "$rest" ]; then stop_node "$rest"; else echo "usage: stop <name>"; fi ;;
      *)      if ! known "$name"; then
                echo "unknown node or command \"$name\": $(names | tr '\n' ' ')"
              elif [ -z "$rest" ]; then
                echo "usage: $name COMMAND"
              else
                send "$name" "$rest" || true
              fi ;;
    esac
  done
}
 
case "${1:-}" in
  start)
    build
    for name in $(names); do start_node "$name"; sleep 0.3; done
    wait_up
    console ;;
  start-node)
    [ -n "${2:-}" ] || usage
    [ -f "$STATE/cp.txt" ] || build
    start_node "$2" ;;
  stop)
    if [ -n "${2:-}" ]; then stop_node "$2"; else stop_all; fi ;;
  status)
    status ;;
  cmd)
    [ $# -ge 3 ] || usage
    name=$2; shift 2
    known "$name" || { echo "$name is not in $CONF: $(names | tr '\n' ' ')"; exit 1; }
    from=$(( $(wc -l < "logs/$name.log") + 1 ))
    send "$name" "$*"
    echo "(following logs/$name.log: Ctrl+C stops following, $name keeps running)"
    tail -n +"$from" -f "logs/$name.log" ;;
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
 
