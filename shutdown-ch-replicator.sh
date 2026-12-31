#!/bin/sh
# Stops the ClickHouse replicator that startup-ch-replicator.sh has started.
# Nothing gets lost: the next start continues where this one stopped.

cd "$(dirname "$(readlink -f "$0")")" || exit 1

# The replicator holds a lock on this file for as long as it runs.
is_running() {
    [ -f replicator.pid ] && ! flock -n replicator.pid true
}

# True if systemd runs the replicator of this directory, see "Run it as a service" in README.md.
is_service() {
    case $(systemctl is-active clickhouse-replicator 2>/dev/null) in
        active | activating | reloading | deactivating) ;;
        *) return 1 ;;
    esac
    [ "$(systemctl show -p WorkingDirectory clickhouse-replicator | cut -d= -f2-)" -ef "$PWD" ]
}

if ! is_running; then
    if is_service; then
        echo "The replicator runs as a service. Stop it with: sudo systemctl stop clickhouse-replicator" >&2
        exit 1
    fi
    echo "The replicator is not running."
    exit 0
fi

pid=$(cat replicator.pid)
if ! kill "$pid"; then
    echo "The replicator (process $pid) is still running. Run this script as the user who started it, $(stat -c %U "/proc/$pid")." >&2
    exit 1
fi
echo "Stopping ..."

tries=0
while is_running; do
    tries=$((tries + 1))
    if [ "$tries" -eq 120 ]; then
        echo "It did not stop within a minute, so it is ended by force. The next start repeats what it was copying."
        kill -KILL "$pid"
    elif [ "$tries" -gt 140 ]; then
        echo "The replicator (process $pid) cannot be stopped." >&2
        exit 1
    fi
    sleep 0.5
done
flock -n replicator.pid truncate -s 0 replicator.pid    # not if it has just been started again
echo "The replicator has stopped."
