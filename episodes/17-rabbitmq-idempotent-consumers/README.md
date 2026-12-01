# 17 — Idempotent consumers: make duplicates harmless

**Level:** Senior  
**Episode:** Idempotent consumers: make duplicates harmless  
**Language:** English  
**Code:** Java 21 · Maven · RabbitMQ Java client · PostgreSQL (plain JDBC) · Docker Compose  
**Requires:** [16 — The ack gap](../16-rabbitmq-ack-gap/README.md)  
**Reading time:** about 15 minutes, plus the experiments

## YouTube

https://www.youtube.com/watch?v=yMWPgX_T-U8

This README is the **written version of the lesson**. It tells the same story as the video, with more room for the reasoning and for the code. You can read it before the video, after it, or instead of it. Everything it describes can be run on your machine with `./run.sh`.

> **The one sentence of this episode**
>
> **Make a repeated delivery harmless by committing a deduplication marker and the business change in the same transaction.**

> **Learning-project disclaimer:** nothing real happens in this project. The "points" are rows in a throwaway local database, and the passwords in `docker-compose.yml` are for that database only. The code is illustrative, not production-ready. The terminal demos in the video run this project against a real RabbitMQ and a real PostgreSQL.

## Learning objectives

After this episode you should be able to:

- Define **idempotency key**, **inbox table** and **atomic commit**.
- Name the two ways one order reaches a consumer twice, and say why neither the delivery tag nor the redelivered flag can recognise it.
- Explain why a marker committed before the business change can lose an order, and why one transaction around both cannot.
- Say why the acknowledgement is the last line of the handler.
- Say what an inbox does **not** cover: an effect outside the database, a marker in another database, and the growth of the table.
- Read the code of the demos and say which statement is the marker, which transaction makes it atomic, and where the ack happens.

## Contents

1. [The problem: one order, paid twice](#the-problem-one-order-paid-twice)
2. [The vocabulary](#the-vocabulary)
3. [Experiment 1: the same order, twice](#experiment-1-the-same-order-twice)
4. [Experiment 2: a marker that commits first](#experiment-2-a-marker-that-commits-first)
5. [Experiment 3: one transaction](#experiment-3-one-transaction)
6. [The rule](#the-rule)
7. [Read the code](#read-the-code)
8. [Try it yourself](#try-it-yourself), [where it fits](#where-it-fits), [things that surprise people](#things-that-surprise-people), [summary](#summary) and [what this project does not cover](#what-this-project-does-not-cover)

| Video scene | Where it is in this README |
|---|---|
| Cold open "One order, three deliveries", recap "Two ways to see the same message twice", "Make a repeat harmless" | [The problem](#the-problem-one-order-paid-twice), [The rule](#the-rule) |
| Board and demo "The same order, twice" | [Experiment 1](#experiment-1-the-same-order-twice) |
| "One order, three deliveries, one event ID", "A table that remembers events" | [The vocabulary](#the-vocabulary), [Read the code](#read-the-code) |
| Challenge "Where did the order go?", board and demo "A marker that commits first" | [Experiment 2](#experiment-2-a-marker-that-commits-first) |
| "Take the gap away", "One transaction around both" | [Experiment 3](#experiment-3-one-transaction), [Read the code](#read-the-code) |
| Board and demo "One transaction, two copies, one crash" | [Experiment 3](#experiment-3-one-transaction) |
| "An inbox: when it fits", challenge "The worker must also send an email" | [Where it fits](#where-it-fits), [Try it yourself](#try-it-yourself) |
| Recap | [Summary](#summary) |

## The problem: one order, paid twice

An order, `ord_1041`, is worth 50 loyalty points. A worker, `points-worker`, reads the order event from the queue `loyalty.points`, adds the points to customer `cus_77` in PostgreSQL, and acknowledges the message.

That sounds safe, and it is, until the **same event reaches the worker twice**. There are two ways, and the first one is the [previous episode](../16-rabbitmq-ack-gap/README.md):

```mermaid
flowchart LR
  subgraph A["1. The worker dies before the ack"]
    direction LR
    a1["deliver evt_0001"] --> a2["add 50 points"] --> a3["crash"] --> a4["RabbitMQ redelivers evt_0001"]
  end
  subgraph B["2. The producer retries"]
    direction LR
    b1["publish evt_0001"] --> b2["confirmation lost"] --> b3["publish evt_0001 again"] --> b4["two messages in the queue"]
  end
```

In the first case there is one message, delivered twice, and the second delivery carries the `redelivered` flag. In the second case there are **two messages**: the broker has no way to know the second is a copy, so nothing marks it. The RabbitMQ Reliability Guide describes both, and says consumers must be ready for them.

The fix is not to prevent the duplicates (you cannot, with at-least-once delivery) but to make them **harmless**.

## The vocabulary

Three terms, each tied to a place in the code:

- **Idempotency key.** The identifier that tells the consumer two messages are the same event. Here it is the event ID, `evt_0001`: created once by the producer ([`OrderEvent.java`](src/main/java/com/fromdevtodev/rabbitmq/idempotent/OrderEvent.java)), carried inside every copy, and the same on every retry. It is **not** the delivery tag (new on every delivery, scoped to one channel) and **not** the redelivered flag (only a hint, and `false` on a producer's retry).
- **Inbox table.** A table with one row per event the service has handled, with the event ID as its primary key ([`Database.java`](src/main/java/com/fromdevtodev/rabbitmq/idempotent/Database.java)). The database itself refuses a second row for the same event.
- **Atomic commit.** One transaction that writes the marker and the business change together: both are committed, or neither is ([`Awards.java`](src/main/java/com/fromdevtodev/rabbitmq/idempotent/Awards.java)).

## Experiment 1: the same order, twice

**Predict first.** One order, worth 50 points, is published twice with the same event ID. The worker adds the points for every message it gets, and then acknowledges. How many points does `cus_77` have at the end?

Start the two containers, then run the experiment (it starts from empty tables, so you can repeat it):

```bash
./run.sh up
./run.sh experiment1
```

<details>
<summary>The raw commands behind it</summary>

```bash
mvn -q exec:java -Dexec.args="reset"
mvn -q exec:java -Dexec.args="setup"
mvn -q exec:java -Dexec.args="publish --first 1 --count 1 --copies 2"
mvn -q exec:java -Dexec.args="work --mode naive --work-ms 300 --limit 2"
mvn -q exec:java -Dexec.args="balance"
```

</details>

**What you see.** The output below is written from the log format of the code, with illustrative timestamps; your run prints the same lines.

```text
14:02:11.201 [order-service] published evt_0001 (ord_1041), copy 1 of 2
14:02:11.203 [order-service] published evt_0001 (ord_1041), copy 2 of 2 (a retry, simulated)
14:02:12.071 [points-worker] received evt_0001 (ord_1041), redelivered=false
14:02:12.380 [points-worker] awarded 50 points to cus_77 for ord_1041
14:02:12.383 [points-worker] acknowledged evt_0001
14:02:12.384 [points-worker] received evt_0001 (ord_1041), redelivered=false
14:02:12.690 [points-worker] awarded 50 points to cus_77 for ord_1041
14:02:12.692 [points-worker] acknowledged evt_0001
```

and `./run.sh counters` shows `points 100`, `inbox rows 0`, `in the queue 0`.

**Why.** The program does not run a real network failure: `--copies 2` publishes the same event twice, which is what a producer does when it retries after a confirmation that never arrived. Both deliveries say `redelivered=false`, because the second one is a new message, not a redelivery. Nothing in the message, and nothing in the worker, remembers that `evt_0001` was already handled. No step failed, and the customer has 100 points for an order worth 50.

**Verdict.** The first version works exactly as written, and that is the problem.

## Experiment 2: a marker that commits first

The obvious fix is a table that remembers events. Before the worker adds the points it records the event ID, and a second record for the same ID is refused. But **when** the marker is committed matters.

**Predict first.** In this version the worker inserts the marker and commits. Then, in a second transaction, it adds the points. The worker dies between the two, and RabbitMQ redelivers the message. What is the balance of `cus_77` once a second worker has handled it?

```bash
./run.sh experiment2
```

<details>
<summary>The raw commands behind it</summary>

```bash
mvn -q exec:java -Dexec.args="reset"
mvn -q exec:java -Dexec.args="setup"
mvn -q exec:java -Dexec.args="publish --first 1 --count 1"
mvn -q exec:java -Dexec.args="work --name points-worker-1 --mode marker-first --crash after-marker --work-ms 300"   # halts itself
mvn -q exec:java -Dexec.args="work --name points-worker-2 --mode marker-first --work-ms 300 --limit 1"
```

</details>

**What you see** (illustrative timestamps):

```text
14:05:20.110 [points-worker-1] received evt_0001 (ord_1041), redelivered=false
14:05:20.420 [points-worker-1] demo crash: after the inbox row was committed, before the points (the JVM halts now)
14:05:25.870 [points-worker-2] received evt_0001 (ord_1041), redelivered=true
14:05:26.180 [points-worker-2] duplicate evt_0001: already in the inbox, skipped
14:05:26.183 [points-worker-2] acknowledged evt_0001
```

and `./run.sh counters` shows `points 0`, `inbox rows 1`, `in the queue 0`.

**Why.** The marker and the points were two separate commits, and a crash can always fall between two commits. The redelivery finds the marker, concludes that the work was done, and skips it. The inbox says the order was handled once; the customer has no points. The order was processed **zero** times.

**Verdict.** A marker without its change is worse than no marker: the system now believes something that is false, and nothing will ever correct it.

## Experiment 3: one transaction

Now the marker and the change share one transaction. This time the demo is harder on the worker: the order is published twice (the producer's retry), and the first worker is killed **after the commit and before the ack**.

**Predict first.** How many points does `cus_77` have at the end, and how many rows does the inbox hold?

```bash
./run.sh experiment3
```

<details>
<summary>The raw commands behind it</summary>

```bash
mvn -q exec:java -Dexec.args="reset"
mvn -q exec:java -Dexec.args="setup"
mvn -q exec:java -Dexec.args="publish --first 1 --count 1 --copies 2"
mvn -q exec:java -Dexec.args="work --name points-worker-1 --mode atomic --crash after-commit --work-ms 300"   # halts itself
mvn -q exec:java -Dexec.args="work --name points-worker-2 --mode atomic --work-ms 300 --limit 2"
```

</details>

**What you see** (illustrative timestamps):

```text
14:08:40.052 [points-worker-1] received evt_0001 (ord_1041), redelivered=false
14:08:40.371 [points-worker-1] awarded 50 points to cus_77 for ord_1041
14:08:40.372 [points-worker-1] demo crash: after the database commit, before the ack (the JVM halts now)
14:08:46.015 [points-worker-2] received evt_0001 (ord_1041), redelivered=true
14:08:46.330 [points-worker-2] duplicate evt_0001: already in the inbox, skipped
14:08:46.333 [points-worker-2] acknowledged evt_0001
14:08:46.334 [points-worker-2] received evt_0001 (ord_1041), redelivered=false
14:08:46.650 [points-worker-2] duplicate evt_0001: already in the inbox, skipped
14:08:46.652 [points-worker-2] acknowledged evt_0001
```

and `./run.sh counters` shows `points 50`, `inbox rows 1`, `in the queue 0`.

**Why.** The commit went through, so the customer already had 50 points and the marker was in the table when the worker died. Nothing was acknowledged, so both messages came back. The redelivery found the marker and was skipped; so was the producer's copy. The two sources of duplicates, handled by the same code: three deliveries, one effect. (That the unacknowledged message comes back **first** is the usual behaviour, not a guarantee; the count of 50 does not depend on the order.)

**Verdict.** The repeat was harmless. The price is one extra insert per message and one extra table.

## The rule

> **Make a repeated delivery harmless by committing a deduplication marker and the business change in the same transaction.**

What it does **not** promise: it does not make the *effect* happen exactly once outside the database, it does not order messages, and it does not clean itself up.

## Read the code

Small supporting pieces, which you can skip: `Args.java` (parses `--name value`), `Log.java` (one line per event), `EventJson.java` (the message is UTF-8 JSON), `Setup.java` and `Mode.java` / `Crash.java` (the names of the three versions and of the crash points, which are demo hooks, not part of the pattern).

| Class | Role |
|---|---|
| `App` | Entry point: `setup`, `publish`, `work`, `balance`, `reset` |
| `Topology` | The exchange `orders`, the queue `loyalty.points`, the binding |
| `Publisher` | The producer; `--copies 2` publishes each order twice |
| `PointsWorker` | The consumer: one message at a time, manual ack, **ack last** |
| `Awards` | The three versions of the database logic |
| `Database` | The two tables and the JDBC connection |
| `OrderEvent` | The message; its event ID is the idempotency key |

Walk through it in the order an experiment runs.

### 1. The commands

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/idempotent/App.java#commands -->
```java
switch (args[0]) {
    case "setup" -> Setup.run();
    case "publish" -> Publisher.publish(
            options.number("first", 1),
            options.number("count", 1),
            (int) options.number("copies", 1));
    case "work" -> PointsWorker.run(
            options.text("name", "points-worker"),
            Mode.parse(options.text("mode", "atomic")),
            Crash.parse(options.text("crash", "none")),
            options.number("work-ms", 500),
            options.number("limit", 0));
    case "balance" -> balance();
    case "reset" -> reset();
```
<!-- /snippet -->

`work` takes the `--mode` (which version of `Awards` runs) and the `--crash` (where the demo kills it). Everything else is plumbing.

### 2. The broker side

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/idempotent/Topology.java#topology -->
```java
static void declare(Channel channel) throws IOException {
    channel.exchangeDeclare(EXCHANGE, BuiltinExchangeType.DIRECT, true);
    channel.queueDeclare(QUEUE, true, false, false, Map.of("x-queue-type", "classic"));
    channel.queueBind(QUEUE, EXCHANGE, ROUTING_KEY);
}
```
<!-- /snippet -->

> **Not explained here.** The queue is durable and the messages are persistent: that is [episode 11](../11-rabbitmq-durability/README.md). The producer does not wait for confirmations: that is a later episode.

### 3. The producer

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/idempotent/Publisher.java#publish -->
```java
static void publish(long first, long count, int copies) throws IOException, TimeoutException {
    try (Connection connection = Topology.connect("order-service");
         Channel channel = connection.createChannel()) {
        Topology.declare(channel);
        for (long seq = first; seq < first + count; seq++) {
            OrderEvent event = OrderEvent.of(seq);
            for (int copy = 1; copy <= copies; copy++) {
                channel.basicPublish(Topology.EXCHANGE, Topology.ROUTING_KEY, properties(event), EventJson.toBytes(event));
                Log.info("order-service", "published " + event.eventId() + " (" + event.orderId() + ")"
                        + (copies > 1 ? ", copy " + copy + " of " + copies + (copy > 1 ? " (a retry, simulated)" : "") : ""));
            }
        }
    }
}
```
<!-- /snippet -->

The event ID comes from the event, not from the loop: every copy of an order has the same one.

### 4. The two tables

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/idempotent/Database.java#schema -->
```java
private static final String BALANCE_TABLE = """
        CREATE TABLE IF NOT EXISTS loyalty_balance (
            customer_id text PRIMARY KEY,
            points      integer NOT NULL)""";

private static final String INBOX_TABLE = """
        CREATE TABLE IF NOT EXISTS inbox (
            event_id    text PRIMARY KEY,
            received_at timestamptz NOT NULL DEFAULT now())""";
```
<!-- /snippet -->

The primary key of `inbox` is the whole mechanism: the database refuses a second row for the same event.

### 5. The marker

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/idempotent/Awards.java#inbox-insert -->
```java
/** True when this event was not in the inbox yet. The primary key does the checking, so there is no read-then-write race. */
private static boolean insertMarker(Connection db, String eventId) throws SQLException {
    try (PreparedStatement statement = db.prepareStatement(
            "INSERT INTO inbox (event_id) VALUES (?) ON CONFLICT (event_id) DO NOTHING")) {
        statement.setString(1, eventId);
        return statement.executeUpdate() == 1;
    }
}
```
<!-- /snippet -->

`ON CONFLICT DO NOTHING` turns a repeat into an update count of 0 instead of an error. There is no read before the write, so no gap between a check and an insert.

### 6. The wrong turn, and the fix

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/idempotent/Awards.java#marker-first -->
```java
private static Outcome markerFirst(Connection db, OrderEvent order, Runnable afterMarker) throws SQLException {
    db.setAutoCommit(true);
    boolean first = insertMarker(db, order.eventId());       // committed on its own
    afterMarker.run();                                       // a crash here leaves the marker and no points
    if (!first) {
        return Outcome.DUPLICATE;
    }
    addPoints(db, order.customerId(), order.points());       // a second, separate transaction
    return Outcome.AWARDED;
}
```
<!-- /snippet -->

Two commits. A crash at `afterMarker.run()` leaves the marker and no points: experiment 2.

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/idempotent/Awards.java#atomic -->
```java
private static Outcome atomic(Connection db, OrderEvent order) throws SQLException {
    db.setAutoCommit(false);
    try {
        boolean first = insertMarker(db, order.eventId());   // 1 row inserted, or 0 if the event is already there
        if (first) {
            addPoints(db, order.customerId(), order.points());
        }
        db.commit();                                         // marker and points commit together, or not at all
        return first ? Outcome.AWARDED : Outcome.DUPLICATE;
    } catch (SQLException | RuntimeException failure) {
        db.rollback();
        throw failure;
    }
}
```
<!-- /snippet -->

One commit. If anything fails before it, `rollback()` removes the marker with the failed change, so a retry starts clean.

### 7. The consumer

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/idempotent/PointsWorker.java#worker -->
```java
DeliverCallback onMessage = (consumerTag, delivery) -> {
    OrderEvent order = EventJson.fromBytes(delivery.getBody());
    long deliveryTag = delivery.getEnvelope().getDeliveryTag();
    Log.info(name, "received " + order.eventId() + " (" + order.orderId() + "), redelivered=" + delivery.getEnvelope().isRedeliver());
    sleep(workMillis);
    try {
        Awards.Outcome outcome = Awards.apply(db, mode, order,
                () -> { if (crash == Crash.AFTER_MARKER) Crash.halt(name, "after the inbox row was committed, before the points"); });
        if (outcome == Awards.Outcome.AWARDED) {
            Log.info(name, "awarded " + order.points() + " points to " + order.customerId() + " for " + order.orderId());
        } else {
            Log.info(name, "duplicate " + order.eventId() + ": already in the inbox, skipped");
        }
    } catch (SQLException failure) {
        Log.info(name, "database error, not acknowledging " + order.eventId() + ": " + failure.getMessage());
        stopped.countDown();                                 // the connection closes, RabbitMQ delivers the message again
        return;
    }
    if (crash == Crash.AFTER_COMMIT) {
        Crash.halt(name, "after the database commit, before the ack");
    }
    channel.basicAck(deliveryTag, false);                    // the ack comes last
    Log.info(name, "acknowledged " + order.eventId());
    if (limit > 0 && handled.incrementAndGet() >= limit) {
        stopped.countDown();
    }
};
channel.basicConsume(Topology.QUEUE, false, onMessage, consumerTag -> stopped.countDown());
```
<!-- /snippet -->

The ack is the last line. Acknowledging before the commit would turn a duplicate into a lost order. (The `catch` stops the worker without acknowledging, so the message comes back when the connection closes.)

> **Ignore these for now.** `basicQos(1)` makes the worker take one message at a time (episode 10), and the manual acknowledgement mode is episode 8.

### 8. The tests

<!-- snippet: src/test/java/com/fromdevtodev/rabbitmq/idempotent/IdempotentConsumerTest.java#test -->
```java
@Test
void theNaiveConsumerAwardsThePointsOnEveryDelivery() throws SQLException {
    Assumptions.assumeTrue(Database.reachable(), "needs PostgreSQL: ./run.sh up");
    OrderEvent order = OrderEvent.of(1);
    try (Connection db = Database.open()) {
        Awards.apply(db, Mode.NAIVE, order, () -> { });
        Awards.apply(db, Mode.NAIVE, order, () -> { });        // the same event, delivered twice
    }
    assertEquals(2 * OrderEvent.POINTS_PER_ORDER, Database.points(OrderEvent.CUSTOMER));
}

@Test
void theAtomicConsumerAwardsThePointsOnceWhateverTheNumberOfDeliveries() throws SQLException {
    Assumptions.assumeTrue(Database.reachable(), "needs PostgreSQL: ./run.sh up");
    OrderEvent order = OrderEvent.of(1);
    try (Connection db = Database.open()) {
        assertEquals(Awards.Outcome.AWARDED, Awards.apply(db, Mode.ATOMIC, order, () -> { }));
        assertEquals(Awards.Outcome.DUPLICATE, Awards.apply(db, Mode.ATOMIC, order, () -> { }));
        assertEquals(Awards.Outcome.DUPLICATE, Awards.apply(db, Mode.ATOMIC, order, () -> { }));
    }
    assertEquals(OrderEvent.POINTS_PER_ORDER, Database.points(OrderEvent.CUSTOMER));
    assertEquals(1, Database.inboxRows());
}

@Test
void aMarkerCommittedBeforeThePointsLosesThePointsWhenTheWorkerDiesBetweenThem() throws SQLException {
    Assumptions.assumeTrue(Database.reachable(), "needs PostgreSQL: ./run.sh up");
    OrderEvent order = OrderEvent.of(1);
    try (Connection db = Database.open()) {
        assertThrows(IllegalStateException.class, () -> Awards.apply(db, Mode.MARKER_FIRST, order, () -> {
            throw new IllegalStateException("the worker dies here");
        }));
    }
    try (Connection db = Database.open()) {
        // the redelivery finds the marker, concludes that the work was done, and skips it
        assertEquals(Awards.Outcome.DUPLICATE, Awards.apply(db, Mode.MARKER_FIRST, order, () -> { }));
    }
    assertEquals(1, Database.inboxRows());
    assertEquals(0, Database.points(OrderEvent.CUSTOMER));
}

@Test
void aFailureInsideTheAtomicTransactionLeavesNoMarkerBehind() throws SQLException {
    Assumptions.assumeTrue(Database.reachable(), "needs PostgreSQL: ./run.sh up");
    OrderEvent broken = new OrderEvent("evt_0009", "ord_1049", null, 50);   // a customer id of null cannot be stored
    try (Connection db = Database.open()) {
        assertThrows(SQLException.class, () -> Awards.apply(db, Mode.ATOMIC, broken, () -> { }));
    }
    assertEquals(0, Database.inboxRows());                                    // the marker was rolled back with the failed change
}
```
<!-- /snippet -->

The tests that touch the database need `./run.sh up`; without it they are skipped, not failed.

## Try it yourself

1. **Apply the rule.** The worker must also call an email provider over HTTP, after the marker and before the commit, and it crashes after the call. Does the inbox stop the second email? *Answer:* no. The call is outside the database, so no commit covers it. If the provider supports idempotency keys, send the same key on every retry. This is reasoning, not a measurement.
2. **Break the key.** In `Publisher`, make the event ID depend on the copy (for example `evt_0001` and `evt_0001b`) and run experiment 3. *Prediction:* two different events, so 100 points. It is arithmetic, not a measurement: the inbox only sees different keys.
3. **Move the ack.** In `PointsWorker`, acknowledge before `Awards.apply` and run experiment 3 with `--crash after-commit` replaced by a crash before the commit (add one). *Prediction:* the message is gone and the order is lost; an ack before the work trades duplicates for loss.
4. **Point at the next failure.** Publish `evt_0002` for the same customer before `evt_0001`. The inbox does not care about order. Does your business logic? That is the next episode.

## Where it fits

An inbox fits when a repeat would cost money or trust, the change is more than a plain overwrite, and every message carries a stable event ID. You may not need one when the change already is idempotent (setting a status to `paid` twice leaves the same row).

Ask three questions first: do the marker and the change live in the same database? Is the ID the same on every copy, retries included? Does the effect stay inside that database?

## Things that surprise people

- **The redelivered flag is not the answer.** It is a hint that a message may have been seen before. A producer's retry is a new message with the flag off, so a consumer that only checks messages with the flag set would miss it (that is reasoning from experiment 1, not a quotation). The Reliability Guide recommends designing the consumer to be idempotent.
- **The inbox grows.** Every event stays until you delete it. A row may only go once no copy of that event can still arrive.
- **Port clash.** RabbitMQ of another episode uses the same ports: run `./run.sh down` there first. PostgreSQL uses 5432.
- **Maven reports an error when a worker "crashes".** That is the demo hook halting the JVM on purpose (the program runs inside Maven's JVM). The experiments carry on.
- **`./run.sh test` skips tests** when PostgreSQL is not up. That is on purpose, so it never pretends to have tested what it could not.

## Summary

- The same event can reach a consumer twice, from a crash before the ack or from a producer's retry.
- The event ID is the idempotency key. An inbox table with that key as primary key remembers what was handled.
- The marker and the business change commit together, and the ack comes last.

**Next:** message ordering. An inbox answers "have I seen this event?", not "did it arrive in the right order?".

## What this project does not cover

Publisher confirms and how a producer detects a lost confirmation; calling an external system safely (provider idempotency keys, reconciliation); a marker and a change in two databases; the clean-up policy of the inbox; message ordering; concurrent consumers handling the same event at the same moment; and the transactional outbox, which solves the producer's side of the same problem.
