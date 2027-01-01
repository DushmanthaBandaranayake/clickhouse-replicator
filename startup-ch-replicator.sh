#!/bin/sh
# Starts the ClickHouse replicator in the background, where it keeps running after you log out.
# Stop it with shutdown-ch-replicator.sh.
#
# startup-ch-replicator.sh --check changes nothing. It only reports whether the tables can be replicated.

cd "$(dirname "$(readlink -f "$0")")" || exit 1
log=logs/replicator.log         # a new file every day, old ones are compressed and kept for 30 days
console=logs/console.log        # what Java itself prints; normally empty

fail() {
    echo "$*" >&2
    exit 1
}

# True if systemd runs the replicator of this directory, see "Run it as a service" in README.md.
is_service() {
    case $(systemctl is-active clickhouse-replicator 2>/dev/null) in
        active | activating | reloading | deactivating) ;;
        *) return 1 ;;
    esac
    [ "$(systemctl show -p WorkingDirectory clickhouse-replicator | cut -d= -f2-)" -ef "$PWD" ]
}

require_files() {
    [ -f clickhouse-replicator.jar ] || fail "$PWD/clickhouse-replicator.jar is missing."
    [ -f application.yml ] || fail "$PWD/application.yml is missing. Copy deploy/application.example.yml to it and fill it in."
    [ -r application.yml ] || fail "You may not read application.yml. Run this script as its owner, $(stat -c %U application.yml)."
}

# Sets $java to the Java in the folder jre if there is one, otherwise to an installed one. An old one does not do.
find_java() {
    own=$PWD/jre/bin/java
    [ ! -f "$own" ] || [ -x "$own" ] || chmod +x jre/bin/*      # the permission gets lost if Windows unpacks the zip file
    found="none was found"
    for java in "$own" "$JAVA_HOME/bin/java" java; do
        version=$("$java" -version 2>&1 | sed -n 's/.* version "\([^"]*\)".*/\1/p')
        major=${version%%[!0-9]*}
        [ "${major:-0}" -lt 21 ] || return 0
        [ -z "$version" ] || found="this server only has Java $version"
    done
    [ ! -f "$own" ] || echo "The Java in the folder jre does not work here: $("$own" -version 2>&1 | head -n 3)" >&2
    fail "The replicator needs Java 21 or newer, but $found. It can have its own Java in the folder jre, see README.md."
}

if [ "$*" = --check ]; then
    require_files
    find_java
    exec "$java" -jar clickhouse-replicator.jar --check --logging.level.root=WARN
fi
[ $# -eq 0 ] || fail "Usage: $0 [--check]"

if is_service; then
    echo "The replicator is already running as a service."
    exit 0
fi
[ -w . ] || fail "You may not write to $PWD. Run this script as its owner, $(stat -c %U .)."

# Java inherits this lock and holds it for as long as it runs. The file contains its process ID.
exec 9>>replicator.pid
if ! flock -n 9; then
    echo "The replicator is already running (process $(cat replicator.pid))."
    exit 0
fi

require_files
find_java
mkdir -p logs && touch "$log" "$console" || exit 1
log_size=$(stat -c %s "$log")
console_size=$(stat -c %s "$console")

# Everything that has been written since this start
output() {
    [ "$(stat -c %s "$log")" -ge "$log_size" ] || log_size=0    # a new file has begun in the meantime
    tail -c "+$((console_size + 1))" "$console"
    tail -c "+$((log_size + 1))" "$log"
}

# setsid keeps Ctrl+C and the end of the terminal away from it
setsid "$java" -Xmx1g -XX:+ExitOnOutOfMemoryError -jar "$PWD/clickhouse-replicator.jar" --logging.file.name="$log" \
    --logging.logback.rollingpolicy.max-history=30 --logging.threshold.console=OFF </dev/null >>"$console" 2>&1 &
pid=$!
echo "$pid" >replicator.pid
echo "Starting ..."

tries=0
until output | grep -q "Started ReplicatorApplication"; do
    if ! kill -0 "$pid" 2>/dev/null; then
        : >replicator.pid
        echo "The replicator could not start." >&2
        if output | grep -q "^Description:"; then
            output | sed -n '/^Description:/,$p' >&2
        else
            output | grep -v "^[[:space:]]*at " | tail -n 30 >&2
        fi
        exit 1
    fi
    tries=$((tries + 1))
    [ "$tries" -lt 120 ] || fail "It is still starting after a minute. See $PWD/$log"
    sleep 0.5
done

echo "The replicator is running (process $pid)."
echo "Dashboard: http://localhost:$(output | sed -n 's/.*Tomcat started on port \([0-9]*\).*/\1/p')"
echo "Log:       $PWD/$log"

# A wrong password or address shows up right away
sleep 3
problems=$(output | sed -n 's/^[^ ]* *WARN [0-9]* --- \[[^]]*\] \[[^]]*\] [^ ]* *: /- /p')
if [ -n "$problems" ]; then
    echo
    echo "But it reports a problem:"
    echo "$problems"
fi
