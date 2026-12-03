# 18 — Message ordering in RabbitMQ: what is guaranteed and what is not

**Level:** Senior  
**Episode:** Message ordering in RabbitMQ: what is guaranteed and what is not  
**Language:** English  
**Code:** Java 21 · Maven · RabbitMQ Java client · PostgreSQL (plain JDBC) · Docker Compose  
**Requires:** [17 — Idempotent consumers](../17-rabbitmq-idempotent-consumers/README.md)  
**Reading time:** about 15 minutes, plus the experiments

## YouTube

https://www.youtube.com/watch?v=hRGuOy-ZaZk

This README is the **written version of the lesson**. It tells the same story as the video, with more room for the reasoning and for the code. You can read it before the video, after it, or instead of it. Everything it describes can be run on your machine with `./run.sh`.

> **The one sentence of this episode**
>
> **RabbitMQ preserves order only for one queue with one consumer and no requeues; retries and parallel consumers break it.**

> **Learning-project disclaimer:** nothing real happens in this project. The "orders" are rows in a throwaway local database, nothing is paid or cancelled, and the passwords in `docker-compose.yml` are for that database only. The code is illustrative, not production-ready.

## Learning objectives

After this episode you should be able to:

- Define **ordering guarantee**, **single active consumer** and **sequence number check**.
- Say exactly what RabbitMQ promises about order, and name the three situations in which the order of the *work* still goes wrong.
- Explain why a second consumer, and a retry through a retry queue, each turn a correct delivery order into a wrong final state.
- Predict what happens when single active consumer is on but the retry is still there, and say why the sequence number check is also needed.
- Say when this design does not fit.
- Read the code of the demos and say which line is the check, which argument is the single active consumer, and where an event is sent back to the retry queue.

## Contents

1. [The problem: paid, then cancelled, and the order ends paid](#the-problem-paid-then-cancelled-and-the-order-ends-paid)
2. [The vocabulary](#the-vocabulary)
3. [Experiment 1: one queue, one worker](#experiment-1-one-queue-one-worker)
4. [Experiment 2: two workers](#experiment-2-two-workers)
5. [Experiment 3: a retry](#experiment-3-a-retry)
6. [Experiment 4: one active consumer and a sequence check](#experiment-4-one-active-consumer-and-a-sequence-check)
7. [The rule](#the-rule)
8. [Read the code](#read-the-code)
9. [Try it yourself](#try-it-yourself), [where it fits](#where-it-fits), [things that surprise people](#things-that-surprise-people), [summary](#summary) and [what this project does not cover](#what-this-project-does-not-cover)

| Video scene | Where it is in this README |
|---|---|
| Cold open "Paid, then cancelled", "Three beliefs about order" | [The problem](#the-problem-paid-then-cancelled-and-the-order-ends-paid) |
| Board and demo "One queue, one worker" | [Experiment 1](#experiment-1-one-queue-one-worker) |
| Concept sentence, "What the documentation promises" | [The vocabulary](#the-vocabulary), [The rule](#the-rule) |
| Board and demo "Two workers, one queue" | [Experiment 2](#experiment-2-two-workers) |
| Board and demo "A retry through a retry queue" | [Experiment 3](#experiment-3-a-retry) |
| "One argument on the queue", challenge "One active consumer, a late retry" | [Experiment 4](#experiment-4-one-active-consumer-and-a-sequence-check), [Try it yourself](#try-it-yourself) |
| "Apply an event only if it is the next one", board and demo "One consumer, one check" | [Experiment 4](#experiment-4-one-active-consumer-and-a-sequence-check), [Read the code](#read-the-code) |
| "Order per order: when it fits", challenge "Thousands of orders" | [Where it fits](#where-it-fits), [Try it yourself](#try-it-yourself) |
| Recap | [Summary](#summary) |

## The problem: paid, then cancelled, and the order ends paid

An order, `ord_1041`, produces two events, one after the other: `evt_0001`, **paid**, and `evt_0002`, **cancelled**. The service that owns the order publishes them in that order, on one channel. A worker reads them from the queue `orders.status` and writes each status in PostgreSQL.

The right final state is `cancelled`. And yet the order can end `paid`, with no message lost and no error in any log:

```mermaid
flowchart LR
  subgraph A["What you expect"]
    direction LR
    a1["publish paid #1"] --> a2["publish cancelled #2"] --> a3["apply paid"] --> a4["apply cancelled"] --> a5["status: cancelled"]
  end
  subgraph B["What can happen"]
    direction LR
    b1["publish paid #1"] --> b2["publish cancelled #2"] --> b3["apply cancelled"] --> b4["apply paid"] --> b5["status: paid"]
  end
```

Three beliefs about order are in play. Each sounds natural, and the experiments test each one:

1. A queue delivers in the order of publishing.
2. More consumers keep that order, only faster.
3. A message that fails is retried in its place.

One of the three is true.

## The vocabulary

Three terms, each tied to a place in the code:

| Term | Meaning | Where it lives |
|---|---|---|
| **Ordering guarantee** | The precise promise the broker makes about order: messages published on one channel into one queue are enqueued in that order and delivered in that order. Nothing else. | The documentation; nothing in the code can add to it |
| **Single active consumer** | A queue argument, `x-single-active-consumer`: several consumers may be registered, but the queue delivers to one at a time and the others wait. If the active one goes away, another takes over. | `Topology.declare` |
| **Sequence number check** | The service that owns an entity numbers its events. The worker applies an event only if its number is the next one for that entity. | `Orders.apply`, and the `seq` of `OrderEvent` |

## Experiment 1: one queue, one worker

**Predict first.** Paid (#1) and cancelled (#2) are published one after the other. One worker applies whatever arrives, with no checks. What is the final status?

Start the two containers, then run the experiment (it starts from an empty queue and a new order, so you can repeat it):

```bash
./run.sh up
./run.sh experiment1
```

<details>
<summary>The raw commands behind it</summary>

```bash
mvn -q exec:java -Dexec.args="reset"
mvn -q exec:java -Dexec.args="setup"
mvn -q exec:java -Dexec.args="publish --first 1 --count 2"
mvn -q exec:java -Dexec.args="work --mode naive --limit 2"
mvn -q exec:java -Dexec.args="order"
```

</details>

**What you see.** The output below is written from the log format of the code, with illustrative timestamps; your run prints the same lines.

```text
14:02:11.201 [order-service] published evt_0001: paid #1
14:02:11.203 [order-service] published evt_0002: cancelled #2
14:02:12.071 [worker] received evt_0001: paid #1, attempt 1
14:02:12.380 [worker] applied evt_0001: now paid
14:02:12.382 [worker] acknowledged evt_0001
14:02:12.383 [worker] received evt_0002: cancelled #2, attempt 1
14:02:12.690 [worker] applied evt_0002: now cancelled
14:02:12.692 [worker] acknowledged evt_0002
```

and `./run.sh counters` shows `cancelled`, last event `2`, and nothing waiting.

**Why.** Both messages were published on **one channel** into **one queue**, so they were enqueued in that order and delivered in that order. With one worker, which handles one message at a time, applying follows delivering. This is the ordering guarantee at work.

**Verdict.** Belief one holds, for this exact setup: one channel, one queue, one consumer.

## Experiment 2: two workers

**Predict first.** Same two events, but now two workers read the same queue, "to go faster". Worker 1 takes paid and needs four seconds, because a paid event calls the payment provider. Worker 2 takes cancelled, which needs no provider. What is the final status?

```bash
./run.sh experiment2
```

<details>
<summary>The raw commands behind it</summary>

```bash
mvn -q exec:java -Dexec.args="reset"
mvn -q exec:java -Dexec.args="setup"
mvn -q exec:java -Dexec.args="work --name worker-1 --mode naive --paid-ms 4000 --limit 1"    # terminal 1
mvn -q exec:java -Dexec.args="publish --first 1 --count 1"
mvn -q exec:java -Dexec.args="work --name worker-2 --mode naive --work-ms 300 --limit 1"     # terminal 2
mvn -q exec:java -Dexec.args="publish --first 2 --count 1"
mvn -q exec:java -Dexec.args="order"
```

</details>

**What you see** (written from the log format, illustrative timestamps):

```text
14:05:20.402 [worker-1] received evt_0001: paid #1, attempt 1
14:05:25.118 [worker-2] received evt_0002: cancelled #2, attempt 1
14:05:25.425 [worker-2] applied evt_0002: now cancelled
14:05:25.427 [worker-2] acknowledged evt_0002
14:05:28.410 [worker-1] applied evt_0001: now paid
14:05:28.412 [worker-1] acknowledged evt_0001
```

and `./run.sh counters` shows `paid`, last event `1`.

**Why.** Look at the `received` lines: the queue handed the events out in the order they were published, paid first. The *work* finished in the opposite order, because the two workers run in parallel and the slower one finishes last. The queue keeps the order of **delivery**. Nothing keeps the order of the **work** once two consumers run.

**Verdict.** Belief two is false. Adding consumers does not keep the order: they race.

## Experiment 3: a retry

**Predict first.** One worker again, the same code as in experiment 1, but the payment provider is unreliable: the *first* attempt at a paid event times out and the worker rejects the message with `requeue = false`. The work queue dead-letters it to a retry queue, where it waits two seconds and goes back to the work queue (the design of episodes 13 to 15). What is the final status?

```bash
./run.sh experiment3
```

<details>
<summary>The raw commands behind it</summary>

```bash
mvn -q exec:java -Dexec.args="reset"
mvn -q exec:java -Dexec.args="setup"
mvn -q exec:java -Dexec.args="publish --first 1 --count 2"
mvn -q exec:java -Dexec.args="work --mode naive --flaky paid --limit 3"
mvn -q exec:java -Dexec.args="order"
```

</details>

**What you see** (written from the log format, illustrative timestamps):

```text
14:08:02.115 [worker] received evt_0001: paid #1, attempt 1
14:08:02.420 [worker] provider timeout on evt_0001: nack, requeue=false
14:08:02.422 [worker] received evt_0002: cancelled #2, attempt 1
14:08:02.730 [worker] applied evt_0002: now cancelled
14:08:02.732 [worker] acknowledged evt_0002
14:08:04.425 [worker] received evt_0001: paid #1, attempt 2
14:08:04.733 [worker] applied evt_0001: now paid
14:08:04.735 [worker] acknowledged evt_0001
```

**Why.** A message rejected from a queue with `x-dead-letter-exchange` is **published again** to that exchange, through the retry queue, and back into the work queue. A message that is published again is a new message, and a new message joins the **end** of the queue, behind everything that is already there. Cancelled was already there, so it was applied first. No message was lost and nothing raised an error.

**Verdict.** Belief three is false for this design: a retry through a retry queue is not "in its place". It is also not the same thing as a requeue, which the documentation treats differently: see [things that surprise people](#things-that-surprise-people).

## Experiment 4: one active consumer and a sequence check

Two fixes are needed, because there are two races: one between workers (experiment 2) and one inside the retry (experiment 3).

**Predict first, for half of it.** Turn single active consumer on and nothing else: one worker is active, there is no check. Paid fails once, as in experiment 3. What is the final status, paid or cancelled? (Answer: **paid**. One active consumer removes the race between workers. The retry is a new message at the tail of the queue, and it is still there.)

**The fix.** Declare the queue with single active consumer, and let the worker run the sequence number check:

```bash
./run.sh experiment4
```

<details>
<summary>The raw commands behind it</summary>

```bash
mvn -q exec:java -Dexec.args="reset"
mvn -q exec:java -Dexec.args="setup --sac true"
mvn -q exec:java -Dexec.args="work --name worker-1 --mode checked --flaky paid --limit 4"   # terminal 1
mvn -q exec:java -Dexec.args="work --name worker-2 --mode checked --flaky paid"             # terminal 2
mvn -q exec:java -Dexec.args="publish --first 1 --count 2"
mvn -q exec:java -Dexec.args="order"
```

</details>

**What you see** (written from the log format, illustrative timestamps). Worker 2 is registered on the queue and logs nothing, because it is on stand-by:

```text
14:11:30.050 [worker-1] waiting for messages on 'orders.status', mode checked, flaky paid (Ctrl+C to stop)
14:11:33.200 [worker-2] waiting for messages on 'orders.status', mode checked, flaky paid (Ctrl+C to stop)
14:11:36.100 [worker-1] received evt_0001: paid #1, attempt 1
14:11:36.405 [worker-1] provider timeout on evt_0001: nack, requeue=false
14:11:36.407 [worker-1] received evt_0002: cancelled #2, attempt 1
14:11:36.715 [worker-1] gap: evt_0002 is #2, order at #0: nack, retry
14:11:38.412 [worker-1] received evt_0001: paid #1, attempt 2
14:11:38.720 [worker-1] applied evt_0001: now paid
14:11:38.722 [worker-1] acknowledged evt_0001
14:11:38.723 [worker-1] received evt_0002: cancelled #2, attempt 2
14:11:39.030 [worker-1] applied evt_0002: now cancelled
14:11:39.032 [worker-1] acknowledged evt_0002
```

and `./run.sh counters` shows `cancelled`, last event `2`. On a **classic** queue the documentation does not say which consumer is active first, so in your run it may be worker 2 that logs the lines; the outcome is the same.

**Why.** Cancelled reached the worker before paid had been applied. The check saw the order at event 0 and an event numbered 2, so it did not write: it sent the event to the retry queue too. Paid was in the retry queue first, so it came back first, and was applied (it is the next one). Cancelled came back after it, and was applied as well. The retry still returned late, but the **check** put the events back in order, and a late retry can no longer undo what came after it.

**Verdict.** One consumer at a time removes the race between workers; the sequence number check removes the race of the retry. Neither is enough alone.

## The rule

> **RabbitMQ preserves order only for one queue with one consumer and no requeues; retries and parallel consumers break it.**

What it does **not** promise: the sentence is the short form of the documentation, which says delivery follows enqueue order **except for priorities and redelivery** (a negative acknowledgement with requeue, or a channel that closes with unacknowledged messages, can change the order). The experiments use a dead-letter retry, which is a *new publish* and not a requeue; no experiment requeues. It also does not promise anything across several channels (their messages are interleaved), and it does not keep the order of the *work*.

## Read the code

Small supporting pieces, which you can skip: `Args.java` (parses `--name value`), `Log.java` (one line per event), `EventJson.java` (the message is UTF-8 JSON), `Setup.java` and `Mode.java` (the two modes, `naive` and `checked`), and the demo hooks `--flaky paid` and `--paid-ms`, which make the payment provider fail once or answer slowly. They exist to make a race repeatable; they are not part of the pattern.

| Class | Role |
|---|---|
| `App` | Entry point: `setup`, `publish`, `work`, `order`, `reset` |
| `Topology` | The exchange `orders`, the work queue `orders.status` (optionally with single active consumer), the retry queue and the parking queue |
| `Publisher` | The order service: publishes the events of `ord_1041` one after the other on one channel |
| `OrderWorker` | The consumer: one message at a time, manual ack, ack last; sends a rejected event or a gap to the retry queue |
| `Orders` | The two ways to write a status: whatever arrives, or the sequence number check |
| `XDeath` | Counts the attempts of a message from the `x-death` header (episode 15) |
| `Parking` | Parks an event whose gap never closes (episode 15) |
| `Database` | The `orders` table and the JDBC connection |
| `OrderEvent` | The message: event ID, order ID, type and sequence number |

Walk through it in the order an experiment runs.

### 1. The commands

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/ordering/App.java#commands -->
```java
switch (args[0]) {
    case "setup" -> Setup.run(Boolean.parseBoolean(options.text("sac", "false")));
    case "publish" -> Publisher.publish(
            (int) options.number("first", 1),
            (int) options.number("count", 2));
    case "work" -> OrderWorker.run(
            options.text("name", "worker"),
            Mode.parse(options.text("mode", "naive")),
            options.text("flaky", "none"),
            options.number("work-ms", 300),
            options.number("paid-ms", options.number("work-ms", 300)),
            options.number("limit", 0));
    case "order" -> order();
    case "reset" -> reset();
```
<!-- /snippet -->

`setup --sac true` is the only place the queue's single active consumer is decided. `work --mode checked` selects the sequence number check.

### 2. The table

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/ordering/Database.java#schema -->
```java
private static final String ORDERS_TABLE = """
        CREATE TABLE IF NOT EXISTS orders (
            order_id text PRIMARY KEY,
            status   text NOT NULL,
            last_seq integer NOT NULL)""";
```
<!-- /snippet -->

One row per order. `last_seq` is the number of the last event applied: the whole sequence number check is stored in this one column.

### 3. The broker side

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/ordering/Topology.java#topology -->
```java
static void declare(Channel channel, boolean singleActiveConsumer) throws IOException {
    channel.exchangeDeclare(EXCHANGE, BuiltinExchangeType.DIRECT, true);
    channel.exchangeDeclare(RETRY_EXCHANGE, BuiltinExchangeType.DIRECT, true);

    Map<String, Object> work = new HashMap<>();
    work.put("x-queue-type", "classic");
    work.put("x-dead-letter-exchange", RETRY_EXCHANGE);              // a rejected message goes to the retry path
    if (singleActiveConsumer) {
        work.put("x-single-active-consumer", true);                  // one consumer receives; the others wait
    }
    channel.queueDeclare(QUEUE, true, false, false, work);
    channel.queueBind(QUEUE, EXCHANGE, ROUTING_KEY);

    channel.queueDeclare(RETRY_QUEUE, true, false, false, Map.of(
            "x-queue-type", "classic",
            "x-message-ttl", RETRY_DELAY_MS,                         // wait here ...
            "x-dead-letter-exchange", EXCHANGE));                    // ... and then go back to the work queue
    channel.queueBind(RETRY_QUEUE, RETRY_EXCHANGE, ROUTING_KEY);

    channel.queueDeclare(PARKING_QUEUE, true, false, false, Map.of("x-queue-type", "classic"));
}
```
<!-- /snippet -->

`x-single-active-consumer` is an argument of the work queue, set when the queue is declared. A queue cannot be redeclared with different arguments, so `reset` deletes the queues first. The dead-letter and TTL arguments are the retry path of episode 14: a rejected message goes to the retry queue, waits two seconds and returns to `orders`.

> **Ignore these for now.** The retry path (`x-dead-letter-exchange`, `x-message-ttl`) is episodes 13 and 14. The parking queue is episode 15.

### 4. The producer

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/ordering/Publisher.java#publish -->
```java
static void publish(int first, int count) throws IOException, TimeoutException {
    try (Connection connection = Topology.connect("order-service");
         Channel channel = connection.createChannel()) {
        Topology.require(channel);
        for (int seq = first; seq < first + count; seq++) {
            OrderEvent event = OrderEvent.of(seq);
            channel.basicPublish(Topology.EXCHANGE, Topology.ROUTING_KEY, properties(event), EventJson.toBytes(event));
            Log.info("order-service", "published " + event.eventId() + ": " + event.type() + " #" + event.seq());
        }
    }
}
```
<!-- /snippet -->

The loop runs on **one channel**, which is why the two events are enqueued in this order. Each event carries its `seq`, assigned by the service that owns the order. The producer does not wait for a confirmation here (episode 12).

### 5. The consumer

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/ordering/OrderWorker.java#worker -->
```java
DeliverCallback onMessage = (consumerTag, delivery) -> {
    OrderEvent event = EventJson.fromBytes(delivery.getBody());
    long deliveryTag = delivery.getEnvelope().getDeliveryTag();
    int attempt = XDeath.failures(delivery.getProperties().getHeaders(), Topology.QUEUE) + 1;
    Log.info(name, "received " + event.eventId() + ": " + event.type() + " #" + event.seq() + ", attempt " + attempt);
    sleep(event.type().equals("paid") ? paidMillis : workMillis);

    if (event.type().equals(flaky) && attempt == 1) {
        Log.info(name, "provider timeout on " + event.eventId() + ": nack, requeue=false");
        channel.basicNack(deliveryTag, false, false);        // to the retry queue, and back after the delay
    } else {
        try {
            switch (Orders.apply(db, mode, event)) {
                case APPLIED -> {
                    Log.info(name, "applied " + event.eventId() + ": now " + event.type());
                    channel.basicAck(deliveryTag, false);    // the ack comes last
                    Log.info(name, "acknowledged " + event.eventId());
                }
                case STALE -> {
                    Log.info(name, "stale " + event.eventId() + ": the order is already past seq " + event.seq() + ", skipped");
                    channel.basicAck(deliveryTag, false);
                }
                case GAP -> {
                    if (attempt >= MAX_ATTEMPTS) {
                        Parking.park(channel, delivery, "gap: an earlier event never arrived", attempt);
                        channel.basicAck(deliveryTag, false);
                        Log.info(name, "gap still open after " + attempt + " attempts: parked " + event.eventId());
                    } else {
                        Log.info(name, "gap: " + event.eventId() + " is #" + event.seq() + ", order at #"
                                + Database.lastSeq(db, event.orderId()) + ": nack, retry");
                        channel.basicNack(deliveryTag, false, false);
                    }
                }
            }
        } catch (SQLException failure) {
            Log.info(name, "database error, not acknowledging " + event.eventId() + ": " + failure.getMessage());
            stopped.countDown();                             // the connection closes, RabbitMQ delivers the message again
            return;
        }
    }
    if (limit > 0 && handled.incrementAndGet() >= limit) {
        stopped.countDown();
    }
};
channel.basicConsume(Topology.QUEUE, false, onMessage, consumerTag -> stopped.countDown());
```
<!-- /snippet -->

Read it in three branches. The *flaky* branch rejects with `requeue = false`, so the message dies into the retry path. Otherwise `Orders.apply` decides: `APPLIED` acknowledges, `STALE` acknowledges without writing, `GAP` sends the event back to the retry path, and parks it after three attempts. The ack is the last line of each branch that finishes the event.

> **Ignore these for now.** `basicQos(1)` makes the worker take one message at a time (episode 10), and the manual acknowledgement mode is episode 8. The attempt count and the parking queue are episode 15.

### 6. The check

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/ordering/Orders.java#check -->
```java
static Outcome apply(Connection db, Mode mode, OrderEvent event) throws SQLException {
    if (mode == Mode.NAIVE) {
        write(db, "UPDATE orders SET status = ?, last_seq = ? WHERE order_id = ?", event, -1);
        return Outcome.APPLIED;                                      // the last event to arrive wins
    }
    // One statement, so there is no gap between the check and the write: it matches only if this is the next event of the order.
    int rows = write(db, "UPDATE orders SET status = ?, last_seq = ? WHERE order_id = ? AND last_seq = ?", event, event.seq() - 1);
    if (rows == 1) {
        return Outcome.APPLIED;
    }
    return Database.lastSeq(db, event.orderId()) >= event.seq() ? Outcome.STALE : Outcome.GAP;
}
```
<!-- /snippet -->

In `naive` mode the last event to arrive wins. In `checked` mode there is a single `UPDATE` with `AND last_seq = ?`: it matches only when the order is exactly one event behind this one. Because check and write are one statement, there is no gap between them for another worker to slip into. When it matches nothing, a second read tells the two cases apart: the order is already at this number or past it (**stale**, old news, acknowledge it), or it is behind (**gap**, an earlier event has not arrived, retry later).

### 7. The attempt count

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/ordering/XDeath.java#xdeath -->
```java
/** How many times a consumer rejected this message in {@code queue}; 0 for a message that was never dead-lettered. */
static int failures(Map<String, Object> headers, String queue) {
    if (headers == null || !(headers.get("x-death") instanceof List<?> deaths)) {
        return 0;
    }
    long total = 0;
    for (Object entry : deaths) {
        if (entry instanceof Map<?, ?> death
                && queue.equals(String.valueOf(death.get("queue")))
                && "rejected".equals(String.valueOf(death.get("reason")))
                && death.get("count") instanceof Number count) {
            total += count.longValue();
        }
    }
    return (int) total;
}
```
<!-- /snippet -->

A gap may never close (the earlier event is lost). The attempt count, taken from the `x-death` header, bounds the retries so that a gap ends in the parking queue instead of looping. Explained in episode 15.

### 8. The tests

<!-- snippet: src/test/java/com/fromdevtodev/rabbitmq/ordering/OrderingTest.java#test -->
```java
@Test
void theNaiveConsumerLetsTheLastEventToArriveWin() throws SQLException {
    Assumptions.assumeTrue(Database.reachable(), "needs PostgreSQL: ./run.sh up");
    try (Connection db = Database.open()) {
        Orders.apply(db, Mode.NAIVE, OrderEvent.of(2));          // cancelled arrives first ...
        Orders.apply(db, Mode.NAIVE, OrderEvent.of(1));          // ... and paid arrives late
    }
    assertEquals("paid", Database.status(OrderEvent.ORDER));      // the order was cancelled, and it says paid
}

@Test
void theCheckedConsumerAppliesEventsInSequenceWhateverTheArrivalOrder() throws SQLException {
    Assumptions.assumeTrue(Database.reachable(), "needs PostgreSQL: ./run.sh up");
    try (Connection db = Database.open()) {
        assertEquals(Orders.Outcome.GAP, Orders.apply(db, Mode.CHECKED, OrderEvent.of(2)));      // too soon: paid is missing
        assertEquals(Orders.Outcome.APPLIED, Orders.apply(db, Mode.CHECKED, OrderEvent.of(1)));
        assertEquals(Orders.Outcome.APPLIED, Orders.apply(db, Mode.CHECKED, OrderEvent.of(2)));  // the retry of cancelled
        assertEquals(Orders.Outcome.STALE, Orders.apply(db, Mode.CHECKED, OrderEvent.of(1)));    // a late copy of paid
    }
    assertEquals("cancelled", Database.status(OrderEvent.ORDER));
    assertEquals(2, Database.lastSeq(OrderEvent.ORDER));
}
```
<!-- /snippet -->

The first test is experiment 3 without a broker: cancelled first, paid late, and the order ends paid. The second is the fix: a gap, then the two events in sequence, then a late copy that is stale.

## Try it yourself

1. **Predict the retry.** Reset, then `./run.sh app setup --sac true`, start one worker with `./run.sh app work --mode naive --flaky paid --limit 3` and publish both events from another terminal (`./run.sh app publish`). *Prediction:* the order ends `paid`. One active consumer does not remove the retry, which is the answer to the video's first challenge. This is reasoning, not a measurement.
2. **Apply the rule: thousands of orders.** One active consumer is the throughput of a queue. How would you keep the order of each order while many orders are processed at once? *Answer:* route the events of one order to the same queue, chosen by the order ID, and keep one active consumer per queue. The documentation describes an exchange that hashes the routing key onto several queues for this (`x-modulus-hash`); this project does not run it. Several consumers on one queue, or one channel per order, do not give this.
3. **Weaken the check.** In `Orders`, replace `AND last_seq = ?` by `AND last_seq < ?` and run experiment 4. *Prediction:* cancelled is applied as soon as it arrives, without a gap and without a retry, and paid, coming back later, is then skipped as stale: the order ends `cancelled`. It is reasoning from the SQL. The status is right here only because a later event replaces an earlier one; if paid had to record something of its own (an amount, say), skipping it would lose that, which is why the check asks for the *next* number and not just a later one.
4. **Point at the next failure.** Everything here assumed that the broker keeps the queue itself safe. What happens to a queue, and its order, when the node that holds it fails? That is the next episode.

## Where it fits

Use this design when order matters **inside one entity** (one order, one account), when one consumer at a time can keep up, and when the service that owns the entity can number its events.

It does not fit when order has to hold across **every** entity at once, when one entity needs many parallel consumers, or when nobody can number the events. It also has a price: one active consumer is the throughput of the queue, and a gap means retries, delay and, in the end, the parking queue.

## Things that surprise people

- **A retry is not a requeue.** A rejection with `requeue = false` publishes the message again through the dead-letter exchange: a new message, at the tail. A requeue (`requeue = true`) is a different mechanism that the documentation describes separately, and it too can change the order when there are several consumers. The sentence of the episode says "no requeues" because redelivery is the documented exception to the delivery order.
- **One channel is part of the promise.** Messages published on several channels reach the queue interleaved. Two publisher threads, each with its own channel, give no relative order.
- **Single active consumer is a queue argument, not a policy.** It cannot be set with a policy, and it cannot be changed on an existing queue: delete and declare again.
- **Which consumer is active first is not specified on a classic queue.** Do not write code that assumes it is the first one registered.
- **Port clash.** RabbitMQ of another episode uses the same ports: run `./run.sh down` there first. PostgreSQL uses 5432.
- **`./run.sh test` skips tests** when PostgreSQL is not up. That is on purpose, so it never pretends to have tested what it could not.

## Summary

- The queue keeps the order of delivery for one channel and one queue. It does not keep the order of the work.
- Parallel consumers race, and a retry through a retry queue is a new message at the tail.
- One active consumer at a time, plus a sequence number check per entity, keeps the order of one entity.

**Next:** quorum queues. Order and safety both depend on the queue surviving the loss of a node.

## What this project does not cover

Message priorities; requeueing (`requeue = true`) and its position in the queue; publishing from several channels or services; ordering across entities; the consistent-hash and modulus-hash exchanges that spread many entities over several queues; streams, whose reads are ordered by offset; the numbering of events by the service that owns the entity (here `OrderEvent.of(seq)` simulates it); and how to clean up or reconcile an order whose gap never closes.
