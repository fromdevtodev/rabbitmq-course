#!/usr/bin/env bash
# One command per step of the lesson. Run it from anywhere; it always works inside this folder.
#
#   ./run.sh up              start RabbitMQ and PostgreSQL in Docker
#   ./run.sh experiment1     one queue, one worker: paid then cancelled are applied in that order (the belief that is true)
#   ./run.sh experiment2     two workers: cancelled overtakes a slow paid, and the order ends paid
#   ./run.sh experiment3     one worker and a retry: paid fails once, comes back behind cancelled, and the order ends paid
#   ./run.sh experiment4     single active consumer + sequence number check: the order ends cancelled
#   ./run.sh counters        print the status of the order and the messages in the queues
#   ./run.sh watch           print them twice a second (Ctrl+C to stop)
#   ./run.sh tables          print the orders table with psql
#   ./run.sh test            run the unit tests (the ones that need PostgreSQL are skipped when it is not up)
#   ./run.sh app <args>      run the program with your own arguments, e.g.  ./run.sh app work --mode checked
#   ./run.sh reset           delete the exchanges and queues, and drop the table
#   ./run.sh down            stop RabbitMQ and PostgreSQL and delete their data
#
# Needs: Java 21, Maven, Docker. Every experiment starts from nothing, so you can repeat it.
# The RabbitMQ of another episode uses the same ports: run "./run.sh down" in that episode's folder first.
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

QUEUE=orders.status
RETRY_QUEUE=orders.status.retry
WORK_DIR="$(mktemp -d)"
PIDS=()
trap 'for pid in "${PIDS[@]:-}"; do [[ -z "$pid" ]] || kill "$pid" 2>/dev/null || true; done; rm -rf "$WORK_DIR"' EXIT

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
app() { mvn -q exec:java -Dexec.args="$*"; }
build() { mvn -q -DskipTests compile; }
ctl() { docker compose exec -T rabbitmq rabbitmqctl -q --no-table-headers "$@" 2>/dev/null; }
psql_() { docker compose exec -T postgres psql -U shop -d shop "$@"; }

# "status of ord_1041 | last sequence applied | ready | unacked | in the retry queue"; a table or a queue that does not exist yet shows a dash
counters() {
  local db ready unacked retry
  db="$(psql_ -At -F ' ' -c "SELECT status, last_seq FROM orders WHERE order_id = 'ord_1041'" 2>/dev/null | tr '|' ' ')" || db=""
  [[ -n "$db" ]] || db="- -"
  read -r ready unacked <<<"$(ctl list_queues name messages_ready messages_unacknowledged | awk -v q="$QUEUE" '$1 == q { found = 1; print $2, $3 } END { if (!found) print "- -" }')"
  retry="$(ctl list_queues name messages | awk -v q="$RETRY_QUEUE" '$1 == q { found = 1; print $2 } END { if (!found) print "-" }')"
  read -r status seq <<<"$db"
  printf '%-10s %-6s %-8s %-9s %-6s\n' status seq ready unacked retry
  printf '%-10s %-6s %-8s %-9s %-6s\n' "$status" "$seq" "$ready" "$unacked" "$retry"
}

fresh() { build; app reset; app setup --sac "${1:-false}"; }

# Starts a worker in the background, writing to a file; waits until it says it is waiting for messages.
start_worker() {
  local name="$1"; shift
  mvn -q exec:java -Dexec.args="work --name $name $*" > "$WORK_DIR/$name.log" 2>&1 &
  PIDS+=("$!")
  LAST_PID=$!
  for _ in $(seq 1 60); do grep -q "waiting for messages" "$WORK_DIR/$name.log" 2>/dev/null && return 0; sleep 0.5; done
  echo "The worker $name did not start. Its output:" >&2; cat "$WORK_DIR/$name.log" >&2; return 1
}
wait_for() { for _ in $(seq 1 "$3"); do grep -q "$1" "$2" 2>/dev/null && return 0; sleep 0.5; done; return 1; }

case "${1:-help}" in
  up)
    docker compose up -d --wait
    build
    echo "RabbitMQ and PostgreSQL are up. Management page: http://localhost:15672 (guest / guest, local use only)."
    ;;
  experiment1)
    fresh
    say "1/4  Empty queues; ord_1041 is new"
    counters
    say "2/4  Two events of the order, published one after the other: paid (seq 1), then cancelled (seq 2)"
    app publish --first 1 --count 2
    say "3/4  One worker applies whatever arrives; it stops after 2 deliveries"
    app work --mode naive --limit 2
    say "4/4  Same order in, same order out: the order is cancelled"
    counters
    ;;
  experiment2)
    fresh
    say "1/5  Empty queues; ord_1041 is new"
    counters
    say "2/5  worker-1 starts and takes the paid event; handling it takes 4 s (it calls the payment provider)"
    start_worker worker-1 --mode naive --paid-ms 4000 --limit 1
    app publish --first 1 --count 1
    wait_for "received evt_0001" "$WORK_DIR/worker-1.log" 20 || { echo "worker-1 never received evt_0001" >&2; exit 1; }
    say "3/5  worker-2 starts and takes the cancelled event: it needs no provider call"
    start_worker worker-2 --mode naive --work-ms 300 --limit 1
    app publish --first 2 --count 1
    say "4/5  Both workers finish"
    wait_for "acknowledged evt_0001" "$WORK_DIR/worker-1.log" 30 || { echo "worker-1 did not finish" >&2; exit 1; }
    cat "$WORK_DIR/worker-2.log" "$WORK_DIR/worker-1.log"
    say "5/5  Delivered in order, applied in the wrong one: the order is paid although it was cancelled"
    counters
    ;;
  experiment3)
    fresh
    say "1/4  Empty queues; ord_1041 is new"
    counters
    say "2/4  Two events published in order; the payment provider times out on the first attempt at paid"
    app publish --first 1 --count 2
    say "3/4  One worker, no check: paid fails and waits 2 s in the retry queue; cancelled is applied meanwhile; it stops after 3 deliveries"
    app work --mode naive --flaky paid --limit 3
    say "4/4  The retry came back after cancelled: the order is paid"
    counters
    ;;
  experiment4)
    fresh true
    say "1/5  Queue with single active consumer; ord_1041 is new"
    counters
    say "2/5  worker-1 starts, then worker-2: worker-2 stays on stand-by"
    start_worker worker-1 --mode checked --flaky paid --limit 4
    W1_PID=$LAST_PID
    start_worker worker-2 --mode checked --flaky paid
    say "3/5  Two events published in order; paid fails once; cancelled arrives too soon and is sent to retry as well"
    app publish --first 1 --count 2
    say "4/5  worker-1 applies paid, then cancelled; it stops after 4 deliveries"
    wait "$W1_PID" || true
    cat "$WORK_DIR/worker-1.log"
    echo "-- worker-2 received:"; grep -c "received" "$WORK_DIR/worker-2.log" || true
    say "5/5  The check put them back in order: the order is cancelled"
    counters
    ;;
  counters)
    counters
    ;;
  watch)
    while true; do clear; counters; sleep 0.5; done
    ;;
  tables)
    psql_ -c "SELECT * FROM orders"
    ;;
  test)
    mvn -q test
    echo "Tests finished. The ones that need PostgreSQL are skipped unless ./run.sh up is running."
    ;;
  app)
    shift
    build
    app "$@"
    ;;
  reset)
    build
    app reset
    ;;
  down)
    docker compose down -v
    ;;
  help | -h | --help)
    sed -n '2,15p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
    ;;
  *)
    echo "Unknown command: $1 (try ./run.sh help)" >&2
    exit 2
    ;;
esac
