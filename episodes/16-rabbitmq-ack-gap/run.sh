#!/usr/bin/env bash
# One command per step of the lesson. Run it from anywhere; it always works inside this folder.
#
#   ./run.sh up              start RabbitMQ in Docker
#   ./run.sh experiment1     ack after the work: the worker dies before the ack, and the card is charged twice
#   ./run.sh experiment2     ack before the work: the same kind of crash, and the card is never charged
#   ./run.sh experiment3     ack after the work, with an idempotency key: the redelivery does not charge again
#   ./run.sh counters        print ready, unacknowledged and consumers of the queue, and the charges for ord_1001
#   ./run.sh watch           print the same twice a second (Ctrl+C to stop)
#   ./run.sh test            run the unit tests (no broker needed)
#   ./run.sh app <args>      run the program with your own arguments, e.g.  ./run.sh app work --crash after-save
#   ./run.sh reset           delete the queue and empty the card provider's ledger
#   ./run.sh down            stop RabbitMQ and delete its data
#
# Needs: Java 21, Maven, Docker. Every experiment starts from nothing, so you can repeat it.
# RabbitMQ of another episode uses the same ports: run "./run.sh down" in that episode's folder first.
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

QUEUE="payments.charge"
ORDER="ord_1001"
LEDGER="${ACK_GAP_DATA_DIR:-data}/card-provider.ledger"

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
app() { mvn -q exec:java -Dexec.args="$*"; }
build() { mvn -q -DskipTests compile; }
ctl() { docker compose exec -T rabbitmq rabbitmqctl -q --no-table-headers "$@" 2>/dev/null; }

# How many lines of the card provider's ledger belong to the order: how many times the card was charged.
charges() { if [[ -f "$LEDGER" ]]; then grep -c "|$ORDER|" "$LEDGER" || true; else echo 0; fi; }

# "queue  ready  unacked  consumers  charges"; a queue that does not exist yet shows dashes
counters() {
  printf '%-16s %6s %8s %10s %9s\n' queue ready unacked consumers charges
  ctl list_queues name messages_ready messages_unacknowledged consumers |
    awk -v q="$QUEUE" -v c="$(charges)" '$1 == q { found = 1; printf "%-16s %6s %8s %10s %9s\n", $1, $2, $3, $4, c } END { if (!found) printf "%-16s %6s %8s %10s %9s\n", q, "-", "-", "-", c }'
}

# Polls the broker until the queue shows exactly these numbers. usage: wait_for <ready> <unacked> <consumers|any> <seconds>
wait_for() {
  local ready="$1" unacked="$2" consumers="$3" seconds="$4" r u c i
  for ((i = 0; i < seconds * 4; i++)); do
    read -r r u c <<< "$(ctl list_queues name messages_ready messages_unacknowledged consumers | awk -v q="$QUEUE" '$1 == q { print $2, $3, $4 }')"
    if [[ "${r:-}" == "$ready" && "${u:-}" == "$unacked" && ( "$consumers" == any || "${c:-}" == "$consumers" ) ]]; then return 0; fi
    sleep 0.25
  done
  echo "(the queue did not reach ready $ready, unacked $unacked, consumers $consumers in $seconds s)" >&2
  return 1
}

fresh() { build; app reset; app setup; }

case "${1:-help}" in
  up)
    docker compose up -d --wait
    build
    echo "RabbitMQ is up. Management page: http://localhost:15672 (guest / guest, local use only)."
    ;;
  experiment1)
    fresh
    say "1/5  Nothing yet: the queue is empty and the card provider has no charges"
    counters
    say "2/5  The order service publishes evt_0001: charge order ord_1001, 49.90 EUR"
    app publish --count 1
    counters
    say "3/5  Worker one charges the card, saves the result and dies one step BEFORE the ack (ack after the work, no idempotency key)"
    app work --name payment-worker-1 --ack after-work --crash after-save --charge-ms 2000 --limit 1 || true
    wait_for 1 0 0 30
    counters
    say "4/5  The broker never got the ack, so it redelivers. Worker two charges the card again"
    app work --name payment-worker-2 --ack after-work --charge-ms 2000 --limit 1
    wait_for 0 0 any 30
    say "5/5  The queue is empty, and the ledger says how many times the card was charged"
    counters
    app ledger
    echo
    echo "One message, one order, $(charges) charges. The ack gap is the time between the work and the ack."
    ;;
  experiment2)
    fresh
    say "1/4  Nothing yet: the queue is empty and the card provider has no charges"
    counters
    say "2/4  The order service publishes evt_0001: charge order ord_1001, 49.90 EUR"
    app publish --count 1
    counters
    say "3/4  Worker one acknowledges FIRST, then dies before it charges anything (ack before the work)"
    app work --name payment-worker-1 --ack before-work --crash after-ack --charge-ms 2000 --limit 1 || true
    wait_for 0 0 0 30
    say "4/4  The queue is empty and nothing is left to redeliver. Was the card charged?"
    counters
    app ledger
    echo
    echo "No duplicate, and no payment either: the ack went out before the work existed."
    ;;
  experiment3)
    fresh
    say "1/4  Nothing yet: the queue is empty and the card provider has no charges"
    counters
    say "2/4  The order service publishes evt_0001: charge order ord_1001, 49.90 EUR"
    app publish --count 1
    counters
    say "3/4  Worker one charges with the key pay-ord_1001, saves the result and dies before the ack"
    app work --name payment-worker-1 --ack after-work --crash after-save --idempotency-key on --charge-ms 2000 --limit 1 || true
    wait_for 1 0 0 30
    counters
    say "4/4  Worker two gets the redelivery and sends the same key: the provider answers with the first charge"
    app work --name payment-worker-2 --ack after-work --idempotency-key on --charge-ms 2000 --limit 1
    wait_for 0 0 any 30
    counters
    app ledger
    echo
    echo "Two deliveries, $(charges) charge. This works because the provider supports the key and both deliveries sent the same one."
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
