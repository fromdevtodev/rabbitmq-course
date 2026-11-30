#!/usr/bin/env bash
# One command per step of the lesson. Run it from anywhere; it always works inside this folder.
#
#   ./run.sh up              start RabbitMQ in Docker
#   ./run.sh experiment1     a worker with no limit: the message that can never succeed comes back for ever
#   ./run.sh experiment2     the same orders and a limit of three attempts: the third failure parks the message
#   ./run.sh experiment3     the finished policy: an invalid order is parked at once and an alert is raised; a failure that passes is retried
#   ./run.sh counters        print the three queues: work (ready, unacked), retry, parking, and the consumers
#   ./run.sh watch           print the counters twice a second (Ctrl+C to stop)
#   ./run.sh test            run the unit tests (no broker needed)
#   ./run.sh app <args>      run the program with your own arguments, e.g.  ./run.sh app explain --attempt 3
#   ./run.sh reset           delete the three queues and the two exchanges
#   ./run.sh down            stop RabbitMQ and delete its data
#
# Needs: Java 21, Maven, Docker. Every experiment starts from nothing, so you can repeat it.
# The experiments run the worker in the background and stop it themselves.
# RabbitMQ of another episode uses the same ports: run "./run.sh down" in that episode's folder first.
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
app() { mvn -q exec:java -Dexec.args="$*"; }
build() { mvn -q -DskipTests compile; }
ctl() { docker compose exec -T rabbitmq rabbitmqctl -q --no-table-headers "$@" 2>/dev/null; }

# "queue ready unacked consumers" of the three queues of this episode; a queue that does not exist yet shows dashes
counters() {
  printf '%-30s %6s %8s %10s\n' queue ready unacked consumers
  ctl list_queues name messages_ready messages_unacknowledged consumers |
    awk -v a="notifications.email" -v b="notifications.email.retry" -v c="notifications.email.parking" '
      $1 == a || $1 == b || $1 == c { seen[$1] = sprintf("%-30s %6s %8s %10s", $1, $2, $3, $4) }
      END { n = split(a " " b " " c, order, " "); for (i = 1; i <= n; i++) print (order[i] in seen ? seen[order[i]] : sprintf("%-30s %6s %8s %10s", order[i], "-", "-", "-")) }'
}

fresh() { build; app reset; app setup; }

# Runs the worker in the background for the given number of seconds, then stops it. usage: run_worker 25 --max-attempts 3 ...
run_worker() {
  local seconds="$1"; shift
  mvn -q exec:java -Dexec.args="work $*" &
  local pid=$!
  sleep "$seconds"
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  pkill -f "com.fromdevtodev.rabbitmq.retries.App" 2>/dev/null || true
}

case "${1:-help}" in
  up)
    docker compose up -d --wait
    build
    echo "RabbitMQ is up. Management page: http://localhost:15672 (guest / guest, local use only)."
    ;;
  experiment1)
    fresh
    say "1/4  The three queues are empty and no worker is running"
    counters
    say "2/4  Three orders: evt_0001, evt_0002 (no email address) and evt_0003"
    app publish --first 1 --count 3 --bad 2
    counters
    say "3/4  The worker retries every failure and has no limit (max attempts 0). It runs for 20 seconds."
    run_worker 20 --max-attempts 0 --retry-invalid true --work-ms 1500
    say "4/4  The worker was stopped. evt_0002 is still in the work queue or in the retry queue: nothing ever gave up on it"
    counters
    echo
    echo "Count the lines 'received evt_0002' above: one more every few seconds, and 'earlier failures' grows by one each time."
    ;;
  experiment2)
    fresh
    say "1/3  The three queues are empty"
    counters
    say "2/3  The same three orders"
    app publish --first 1 --count 3 --bad 2
    say "3/3  A limit of three attempts. The worker runs for 14 seconds."
    run_worker 14 --max-attempts 3 --retry-invalid true --work-ms 1500
    counters
    echo
    echo "evt_0002 was received exactly 3 times and is now in the parking queue: the parking queue shows 1."
    ;;
  experiment3)
    fresh
    say "1/4  Four orders: evt_0002 has no email address; evt_0004 is fine, but the provider fails its first two attempts"
    app publish --first 1 --count 4 --bad 2
    say "2/4  The parking watcher starts (it stops with the worker)"
    mvn -q exec:java -Dexec.args="watch-parking --interval-ms 500" &
    WATCHER=$!
    sleep 2
    say "3/4  The worker: three attempts, an invalid order is not retried, and the provider fails evt_0004 twice"
    run_worker 24 --max-attempts 3 --retry-invalid false --provider-fails evt_0004=2 --work-ms 2500
    kill "$WATCHER" 2>/dev/null || true
    wait "$WATCHER" 2>/dev/null || true
    pkill -f "com.fromdevtodev.rabbitmq.retries.App" 2>/dev/null || true
    say "4/4  Result"
    counters
    echo
    echo "One message in the parking queue (evt_0002) and one ALERT line. evt_0004 needed three attempts and raised no alert."
    ;;
  counters)
    counters
    ;;
  watch)
    while true; do clear; counters; sleep 0.5; done
    ;;
  test)
    mvn -q test
    echo "Tests passed."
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
