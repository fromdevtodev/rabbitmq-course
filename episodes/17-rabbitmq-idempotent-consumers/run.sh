#!/usr/bin/env bash
# One command per step of the lesson. Run it from anywhere; it always works inside this folder.
#
#   ./run.sh up              start RabbitMQ and PostgreSQL in Docker
#   ./run.sh experiment1     one order published twice, and a worker that adds the points and then acknowledges: 100 points
#   ./run.sh experiment2     an inbox whose marker commits on its own, and a worker that dies between the marker and the points
#   ./run.sh experiment3     marker and points in one transaction, a producer's retry and a worker that dies before the ack: 50 points
#   ./run.sh counters        print the points, the inbox rows and the messages in the queue
#   ./run.sh watch           print them twice a second (Ctrl+C to stop)
#   ./run.sh tables          print the two tables with psql
#   ./run.sh test            run the unit tests (the ones that need PostgreSQL are skipped when it is not up)
#   ./run.sh app <args>      run the program with your own arguments, e.g.  ./run.sh app work --mode atomic
#   ./run.sh reset           delete the exchange and the queue, and drop the two tables
#   ./run.sh down            stop RabbitMQ and PostgreSQL and delete their data
#
# Needs: Java 21, Maven, Docker. Every experiment starts from nothing, so you can repeat it.
# RabbitMQ of another episode uses the same ports: run "./run.sh down" in that episode's folder first.
# The workers that the experiments kill die on purpose (the program halts the JVM): Maven reports that, and the script goes on.
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

QUEUE=loyalty.points

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
app() { mvn -q exec:java -Dexec.args="$*"; }
build() { mvn -q -DskipTests compile; }
ctl() { docker compose exec -T rabbitmq rabbitmqctl -q --no-table-headers "$@" 2>/dev/null; }
psql_() { docker compose exec -T postgres psql -U loyalty -d loyalty "$@"; }

# "points of cus_77 | rows in the inbox | messages in the queue"; a table or a queue that does not exist yet shows a dash
counters() {
  local db queue
  db="$(psql_ -At -F ' ' -c "SELECT COALESCE((SELECT points FROM loyalty_balance WHERE customer_id = 'cus_77'), 0), (SELECT count(*) FROM inbox)" 2>/dev/null)" || db="- -"
  [[ -n "$db" ]] || db="- -"
  queue="$(ctl list_queues name messages_ready messages_unacknowledged | awk -v q="$QUEUE" '$1 == q { found = 1; print $2 + $3 } END { if (!found) print "-" }')"
  read -r points inbox <<<"$db"
  printf '%-10s %-12s %-14s\n' points "inbox rows" "in the queue"
  printf '%-10s %-12s %-14s\n' "$points" "$inbox" "$queue"
}

fresh() { build; app reset; app setup; }

case "${1:-help}" in
  up)
    docker compose up -d --wait
    build
    echo "RabbitMQ and PostgreSQL are up. Management page: http://localhost:15672 (guest / guest, local use only)."
    ;;
  experiment1)
    fresh
    say "1/4  Empty queue, empty tables"
    counters
    say "2/4  One order, evt_0001, worth 50 points, published twice with the same event ID (a producer that retried)"
    app publish --first 1 --count 1 --copies 2
    counters
    say "3/4  The first version of the worker: add the points, then acknowledge; it stops after 2 deliveries"
    app work --mode naive --work-ms 300 --limit 2
    say "4/4  One order, and the customer has 100 points"
    counters
    ;;
  experiment2)
    fresh
    say "1/5  Empty queue, empty tables"
    counters
    say "2/5  One order, published once"
    app publish --first 1 --count 1
    say "3/5  The marker is committed on its own, and the worker dies before it adds the points"
    app work --name points-worker-1 --mode marker-first --crash after-marker --work-ms 300 || true
    counters
    say "4/5  A second worker: the message is redelivered, the marker is already there"
    app work --name points-worker-2 --mode marker-first --work-ms 300 --limit 1
    say "5/5  The inbox says the order was handled, and the customer has no points"
    counters
    ;;
  experiment3)
    fresh
    say "1/5  Empty queue, empty tables"
    counters
    say "2/5  The same order published twice"
    app publish --first 1 --count 1 --copies 2
    say "3/5  Marker and points in one transaction; the worker dies after the commit and before the ack"
    app work --name points-worker-1 --mode atomic --crash after-commit --work-ms 300 || true
    counters
    say "4/5  A second worker takes both messages: the redelivery and the producer's copy"
    app work --name points-worker-2 --mode atomic --work-ms 300 --limit 2
    say "5/5  Three deliveries, one order, 50 points"
    counters
    ;;
  counters)
    counters
    ;;
  watch)
    while true; do clear; counters; sleep 0.5; done
    ;;
  tables)
    psql_ -c "SELECT * FROM loyalty_balance" -c "SELECT * FROM inbox"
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
    sed -n '2,18p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
    ;;
  *)
    echo "Unknown command: $1 (try ./run.sh help)" >&2
    exit 2
    ;;
esac
