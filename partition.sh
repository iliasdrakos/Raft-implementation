#!/usr/bin/env bash
# Network partition for the Docker cluster: the given nodes leave the main network
# and join a second one, so they can talk only to each other.
# usage: ./partition.sh split <node_name> <node_name>  |  ./partition.sh heal  |  ./partition.sh show
set -euo pipefail

MAIN=raft-kv_default    # the network that docker compose created
SIDE=raft-side          # the minority side of the partition

members() {             # names of the containers on a network
    docker network inspect -f '{{range .Containers}}{{.Name}} {{end}}' "$1" 2>/dev/null || true
}

case "${1:-}" in
    split)
        shift
        [ $# -gt 0 ] || { echo "usage: $0 split <node>..."; exit 1; }
        docker network inspect "$SIDE" >/dev/null 2>&1 || docker network create "$SIDE" >/dev/null
        for n in "$@"; do
            docker network disconnect "$MAIN" "$n"
            docker network connect "$SIDE" "$n"
            echo "$(date +%T.%3N) $n -> $SIDE"    # same clock as the logs (TZ Europe/Athens)
        done ;;
    heal)
        for n in $(members "$SIDE"); do
            docker network disconnect "$SIDE" "$n"
            docker network connect "$MAIN" "$n"
            echo "$(date +%T.%3N) $n -> $MAIN"
        done ;;
    show)
        echo "$MAIN: $(members "$MAIN")"
        echo "$SIDE: $(members "$SIDE")" ;;
    *)
        echo "usage: $0 split <node>... | heal | show"; exit 1 ;;
esac