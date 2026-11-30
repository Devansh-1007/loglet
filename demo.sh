#!/usr/bin/env bash
# Guided five-minute demo: ./demo.sh  (press Enter between steps)
set -euo pipefail
cd "$(dirname "$0")"

if ! command -v java >/dev/null && [ -x "$HOME/.local/opt/jdk/bin/java" ]; then
    export PATH="$HOME/.local/opt/jdk/bin:$HOME/.local/opt/maven/bin:$PATH"
fi
[ -f target/loglet.jar ] || mvn -q package -DskipTests

DATA="$HOME/loglet-demo"
PORT=9192
LOG="$(mktemp)"
BROKER=""

loglet() { java -jar target/loglet.jar "$@" --port "$PORT"; }
say() { printf '\n\033[1;36m== %s\033[0m\n%s\n' "$1" "$2"; }
run() {
    local shown=() arg
    for arg in "$@"; do [[ $arg == *" "* ]] && shown+=("\"$arg\"") || shown+=("$arg"); done
    printf '\033[1;33m$ loglet %s\033[0m\n' "${shown[*]}"
    loglet "$@"
}
pause() { [ -t 0 ] && read -rp $'\n[Enter] next step ' _ || true; }

start_broker() {
    java -jar target/loglet.jar server --data "$DATA" --port "$PORT" >"$LOG" 2>&1 &
    BROKER=$!
    until grep -q listening "$LOG" 2>/dev/null; do sleep 0.1; done
    grep listening "$LOG"
}
cleanup() {
    [ -n "$BROKER" ] && kill "$BROKER" 2>/dev/null && wait "$BROKER" 2>/dev/null || true
    rm -rf "$DATA" "$LOG"
}
trap cleanup EXIT
rm -rf "$DATA"

say "1. Start the broker" "One process, plain Java, no dependencies. Data goes to $DATA."
start_broker
pause

say "2. Create a topic and produce" "Topic 'orders' with 3 partitions. Records with the same key always land in the same partition, so one user's orders stay in order. 'appended' is only printed once the data is fsynced."
run create orders 3
run produce orders auto "order-1001 placed" "order-1001 paid" --key user-42
pause

say "3. Consumer group remembers its position" "The group 'billing' reads everything, commits its offset, and on the next run gets only what is new."
run consume orders 0 --group billing
run produce orders 0 "order-1002 placed" --key user-42
run consume orders 0 --group billing
pause

say "4. Live tail (long-poll)" "A follower waits inside the broker instead of polling. The record shows up the moment it is produced."
java -jar target/loglet.jar consume orders 0 3 --follow --port "$PORT" > >(sed -u 's/^/   [consumer got] /') &
FOLLOW=$!
sleep 1.5
printf '\033[1;33m$ loglet produce orders 0 "order-1003 placed (live)"\033[0m\n'
ACK=$(loglet produce orders 0 "order-1003 placed (live)")
sleep 0.5
echo "   [producer] $ACK"
kill "$FOLLOW" 2>/dev/null; wait "$FOLLOW" 2>/dev/null || true
pause

say "5. Crash test: kill -9" "Killing the broker with no warning, like a power cut, then restarting. Every acknowledged record must come back. Restart only verifies data written after the last fsync checkpoint, so it takes milliseconds."
kill -9 "$BROKER"; wait "$BROKER" 2>/dev/null || true
echo "broker killed"
start_broker
run consume orders 0
pause

say "6. What is on disk" "Each partition is a folder: a segment .log (append-only records), its sparse .index, and the recovery-point checkpoint."
ls -l "$DATA/orders-0"
pause

say "7. Speed" "8 producers, every record acknowledged only after fsync. Group commit lets one fsync cover many requests, which is why this is fast."
run bench --producers 8 --batch 50 --ack fsynced --records 400000 --no-consume

say "Done" "Broker stopped, demo data removed."
