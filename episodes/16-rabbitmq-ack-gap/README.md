# 16 — RabbitMQ: The ACK Gap That Duplicates Payments

**Level:** Senior  
**Episode:** RabbitMQ: The ACK Gap That Duplicates Payments  
**Language:** English  
**Code:** Java 21 · Maven · RabbitMQ Java client · Docker Compose  
**Requires:** [08 — Manual acknowledgements](../08-rabbitmq-manual-ack/README.md)  
**Reading time:** about 20 minutes, plus the experiments

## YouTube

https://www.youtube.com/watch?v=zuQjd2BmOFM

This README is the **written version of the lesson**. It tells the same story as the video, with more room for the reasoning and for the code. You can read it before the video, after it, or instead of it. Everything it describes can be run on your machine with `./run.sh`.

> **The one sentence of this episode**
>
> **If a consumer dies after doing the work but before the ack, RabbitMQ redelivers and the work runs twice.**

> **Learning-project disclaimer:** no card is charged. The "card provider" is a small fake that appends a line to a file, and the worker's crash is produced by the program halting its own JVM, which has the same effect on the broker as a killed process. The code is illustrative, not production-ready (see [What this project does not cover](#what-this-project-does-not-cover)).

## Learning objectives

After this episode you should be able to:

- Define the **ack gap**, **at-least-once delivery** and a **duplicate effect**.
- Point at the exact window in a consumer in which a crash makes the work run twice, and explain why RabbitMQ cannot see it.
- Explain why moving the ack before the work does not close the gap, and what it trades the duplicate for.
- Say what an idempotency key must look like to protect a charge across redeliveries, and what it still leaves unprotected.
- Read the code of the demo and say which lines are inside the gap.

## Contents

1. [The problem: one order, two charges](#the-problem-one-order-two-charges)
2. [The vocabulary](#the-vocabulary)
3. [Experiment 1: the worker dies one step before the ack](#experiment-1-the-worker-dies-one-step-before-the-ack)
4. [The rule](#the-rule)
5. [Experiment 2: the tempting fix, ack first](#experiment-2-the-tempting-fix-ack-first)
6. [Experiment 3: the same crash, with an idempotency key](#experiment-3-the-same-crash-with-an-idempotency-key)
7. [What the key does not cover](#what-the-key-does-not-cover)
8. [Read the code](#read-the-code)
9. [Try it yourself](#try-it-yourself), [where it fits](#where-it-fits), [things that surprise people](#things-that-surprise-people), [summary](#summary) and [what this project does not cover](#what-this-project-does-not-cover)

| Video scene | Where it is in this README |
|---|---|
| Cold open, "One order, two charges" | [The problem](#the-problem-one-order-two-charges) |
| Demo 1 and its board | [Experiment 1](#experiment-1-the-worker-dies-one-step-before-the-ack) |
| The timeline, "Work done, ack not sent", the two terms | [The vocabulary](#the-vocabulary), [The rule](#the-rule) |
| Challenge: ack first, demo 2 and its board, "Moving the ack does not close the gap" | [Experiment 2](#experiment-2-the-tempting-fix-ack-first) |
| Demo 3 and its board, "One key, the same on every delivery" | [Experiment 3](#experiment-3-the-same-crash-with-an-idempotency-key), [Read the code](#read-the-code) |
| "What the key does not cover" | [What the key does not cover](#what-the-key-does-not-cover) |
| Challenge: a new key for every delivery, "Ack after the work: when to use it" | [Try it yourself](#try-it-yourself), [Where it fits](#where-it-fits) |
| Recap | [Summary](#summary) |

## The problem: one order, two charges

An order is placed. The order service publishes one message, `evt_0001`: charge order `ord_1001`, 49.90 EUR. A payment worker takes it, charges the card, saves the result in its own store, and, as the last step, acknowledges the message.

One day the worker dies between the save and the ack. You open the ledger of the card provider:

```text
ch_0001  ord_1001  49.90 EUR
ch_0002  ord_1001  49.90 EUR
```

One message, one order, two charges. No exception was thrown, no message was lost, and the broker's counters look perfectly healthy. The work simply ran twice.

```mermaid
sequenceDiagram
    participant B as RabbitMQ
    participant W1 as payment-worker-1
    participant P as card provider
    participant W2 as payment-worker-2
    B->>W1: deliver evt_0001
    W1->>P: charge ord_1001
    P-->>W1: ch_0001
    Note over W1: the ack gap: work done, ack not sent
    W1--xB: (dies before the ack)
    B->>W2: deliver evt_0001 again (redelivered)
    W2->>P: charge ord_1001
    P-->>W2: ch_0002
```

## The vocabulary

| Term | Meaning | In this project |
|---|---|---|
| **Ack gap** | The window between the moment the work is done and the moment the ack reaches the broker. In it, the job is finished and RabbitMQ does not know. | The lines between `markPaid` and `basicAck` in `PaymentWorker` |
| **At-least-once delivery** | The promise RabbitMQ makes with manual acknowledgements: a message is delivered again until a consumer acknowledges it. At least once, and never promised exactly once. | `basicConsume(..., autoAck = false, ...)` |
| **Duplicate effect** | The work a message triggers running twice. A duplicate *message* is allowed by at-least-once delivery; a duplicate *effect* is the bug. | Two lines in the provider's ledger |

## Experiment 1: the worker dies one step before the ack

You need **Java 21**, **Maven** and **Docker** (with Docker Compose v2). Then:

```bash
./run.sh up
```

This starts RabbitMQ in a container and compiles the project. The management page is at <http://localhost:15672> (user `guest`, password `guest`; local use only). In a second terminal, leave the counters running:

```bash
./run.sh watch
```

That prints the **ready**, **unacked** and **consumers** counters of the queue `payments.charge`, and a fourth number, **charges**: how many times the provider's ledger charged order `ord_1001`.

> **About the output blocks below.** They show the *shape* of what the program prints. The timestamps are illustrative: yours will differ. The counters and the order of the events are what matter, and they follow from the code.

**Predict first.** One message is in the queue. Worker one acknowledges *after* the work and sends no key. It charges the card, saves the result and dies before the ack. Then worker two starts. How many charges does the ledger hold at the end?

```bash
./run.sh experiment1
```

<details>
<summary>The commands behind it</summary>

```bash
mvn -q exec:java -Dexec.args="publish --count 1"
mvn -q exec:java -Dexec.args="work --name payment-worker-1 --ack after-work --crash after-save --limit 1"   # dies before the ack
mvn -q exec:java -Dexec.args="work --name payment-worker-2 --ack after-work --limit 1"                      # gets the redelivery
mvn -q exec:java -Dexec.args="ledger"
```

</details>

**Step 1: worker one does the whole job and dies.** It receives the message, charges the card, saves the result and halts its JVM one line before the ack:

```text
12:00:07.015 [payment-worker-1] received evt_0001 (ord_1001), redelivered=false
12:00:07.016 [payment-worker-1] charging ord_1001 49.90 EUR (no idempotency key)
12:00:11.218 [card-provider] charged ord_1001 49.90 EUR -> ch_0001
12:00:11.219 [payment-store] saved: ord_1001 PAID by ch_0001
12:00:11.220 [payment-worker-1] crashing after the result was saved, before the ack: the JVM halts now, with no clean shutdown
```

The card is already charged: `charges 1`.

**Step 2: the broker puts the message back.** RabbitMQ never received an ack, and the connection closed, so the delivery goes back to the queue: `ready 1`, `unacked 0`, `consumers 0`.

**Step 3: worker two does the job again.** Nothing in the message says that the card was already charged:

```text
12:00:16.402 [payment-worker-2] received evt_0001 (ord_1001), redelivered=true
12:00:16.403 [payment-worker-2] charging ord_1001 49.90 EUR (no idempotency key)
12:00:18.455 [card-provider] charged ord_1001 49.90 EUR -> ch_0002
12:00:18.456 [payment-store] saved: ord_1001 PAID by ch_0002
12:00:18.457 [payment-worker-2] acknowledged evt_0001
```

The queue ends empty, which means that, as far as RabbitMQ is concerned, everything went well. The ledger says otherwise:

```text
card provider ledger
  ch_0001  ord_1001  49.90 EUR
  ch_0002  ord_1001  49.90 EUR
payment store
  ord_1001 PAID ch_0001
  ord_1001 PAID ch_0002
charges for ord_1001: 2
```

**Why.** The ack is the only thing the broker sees. Everything the worker did before it, the charge and the save, happened in other systems. The worker was in the gap: the job was finished, and the broker could not know. A broker's state is not business state: a missing ack does not prove the work was not done.

## The rule

> **If a consumer dies after doing the work but before the ack, RabbitMQ redelivers and the work runs twice.**

Notice what it does *not* say. It does not say that the message is lost, and it does not say that RabbitMQ misbehaved: redelivering an unacknowledged message is exactly what **at-least-once delivery** promises. A duplicate *message* is the price of not losing messages. The bug is the **duplicate effect**: the part of the system that is yours.

The gap can also be an ack that was sent and lost on the way, or a connection that the broker only detects as dead after a while. From the consumer's side all of those look the same: the work is done, and the ack never arrived.

## Experiment 2: the tempting fix, ack first

If the window is between the work and the ack, move the ack before the work: receive, acknowledge, then charge and save. With the ack gone, there is no gap, and so no duplicate.

**Predict first.** Worker one acknowledges first and dies right after the ack, before it charges anything. What do the queue and the ledger show?

```bash
./run.sh experiment2
```

The worker logs `acknowledged evt_0001` and halts. The queue reads `ready 0`, `unacked 0`, `consumers 0`, and the ledger is empty: `charges 0`. There is no duplicate, and there is no payment either. RabbitMQ did what the ack told it to: the message was done. The order is stuck, nobody is told, and nothing reports an error.

Moving the ack does not close the gap. It **moves it**, and changes the failure you get:

| Where the ack goes | A crash in the window gives you | Can you repair it? |
|---|---|---|
| After the work | A duplicate: the work runs twice | Yes: the message exists, and the work can be made safe to repeat |
| Before the work | A loss: the work never runs | No: nothing is left to redeliver, and nothing tells you |

## Experiment 3: the same crash, with an idempotency key

Back to the ack after the work. The fix does not touch the ack and does not touch the crash: it changes what the second delivery does.

An **idempotency key** is a value that the provider remembers: if it sees the same key again, it returns the first answer instead of doing the work again. The worker builds the key from the order, so every delivery of that order carries the same one.

**Predict first.** Same crash as experiment 1, but the charge now carries the key `pay-ord_1001`. How many charges are there at the end? And how many results does our own payment store hold?

```bash
./run.sh experiment3
```

<details>
<summary>The commands behind it</summary>

```bash
mvn -q exec:java -Dexec.args="publish --count 1"
mvn -q exec:java -Dexec.args="work --name payment-worker-1 --ack after-work --crash after-save --idempotency-key on --limit 1"
mvn -q exec:java -Dexec.args="work --name payment-worker-2 --ack after-work --idempotency-key on --limit 1"
mvn -q exec:java -Dexec.args="ledger"
```

</details>

Worker two receives the redelivery, sends the same key, and the provider recognises it:

```text
12:00:16.402 [payment-worker-2] received evt_0001 (ord_1001), redelivered=true
12:00:16.403 [payment-worker-2] charging ord_1001 49.90 EUR (idempotency key pay-ord_1001)
12:00:18.455 [card-provider] key pay-ord_1001 was already used: returning ch_0001, no new charge
12:00:18.456 [payment-store] saved: ord_1001 PAID by ch_0001
12:00:18.457 [payment-worker-2] acknowledged evt_0001
```

```text
card provider ledger
  ch_0001  ord_1001  49.90 EUR
payment store
  ord_1001 PAID ch_0001
  ord_1001 PAID ch_0001
charges for ord_1001: 1
```

Two deliveries, one charge. Look at the second half of the listing, though: the payment store holds **two** lines. The key protected the provider; our own save ran twice. Here the two lines are identical, so nothing breaks. That is the price of this fix, and the next section lists the rest of it.

## What the key does not cover

- **The provider must support it, and remember it.** Some providers do not offer such a key, and some keep a key for a limited time only. If yours does not, this fix does not exist.
- **Your own writes still run twice.** The store above shows it. A write that is not harmless to repeat needs its own guard.
- **A timeout is not a failure.** If the call to the provider times out, you do not know whether the card was charged. Ask again with the *same* key, never with a new one.
- **Overlapping consumers.** A replacement consumer can start while the first one is still running. Two consumers can then both call the provider, and the key is the only thing that keeps the card from being charged twice. Between "look at the record" and "write the record" there is no transaction here: that design is the subject of the next episode.

## Read the code

| File | Role |
|---|---|
| `App` | Entry point: `setup`, `publish`, `work`, `ledger`, `reset` |
| `Publisher` | The order service: publishes payment requests |
| `PaymentWorker` | The consumer: charge, save, ack, in the order you choose, with an optional crash and an optional key |
| `CardProvider` | The pretend provider: a ledger file, with optional idempotency keys |
| `PaymentStore` | The worker's own records: one line per saved result |
| `AckOrder`, `CrashPoint` | Where the ack goes and where the worker dies (the two switches of the experiments) |
| `PaymentRequest`, `EventJson`, `Money`, `Charge`, `Data`, `Args`, `Log`, `Topology`, `Setup`, `Ledger` | Small supporting pieces; you can skip them |

**Follow the execution, in the order the experiments run.**

**1. The order service publishes.** One message, identified by its event ID and carrying the order ID and the amount. It is persistent, and it goes to the queue through the default exchange (episode 4). The publisher does not wait for any answer: publisher confirms are a different mechanism and have their own episode.

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/ackgap/Publisher.java#publish -->
```java
/** Publishes messages {@code first .. first + count - 1}, in that order. */
static void publish(long count, long first) throws IOException, TimeoutException {
    try (Connection connection = Topology.connect("order-service");
         Channel channel = connection.createChannel()) {
        Topology.declareQueue(channel);
        for (long seq = first; seq < first + count; seq++) {
            PaymentRequest request = PaymentRequest.of(seq);
            AMQP.BasicProperties properties = new AMQP.BasicProperties.Builder()
                    .contentType("application/json")
                    .messageId(request.eventId())
                    .deliveryMode(2)
                    .build();
            channel.basicPublish("", Topology.QUEUE, properties, EventJson.toBytes(request));
            Log.info("order-service", "published " + request.eventId() + " (" + request.orderId() + ", "
                    + request.amountText() + ")");
        }
    }
}
```
<!-- /snippet -->

**2. The consumer asks for manual acknowledgement.** The `false` is what makes the broker wait for the worker's answer, and is what gives you at-least-once delivery. (`basicQos(1)` keeps one message in flight, so the counters are easy to read; prefetch is episode 10.)

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/ackgap/PaymentWorker.java#consume -->
```java
channel.basicQos(1);
boolean autoAck = false;  // manual acknowledgement: the worker decides when
channel.basicConsume(Topology.QUEUE, autoAck, onMessage, consumerTag -> stopped.countDown());
```
<!-- /snippet -->

**3. The handler: the gap is in here.** Read the order: receive, charge, save, and only then acknowledge. Everything between `charge` and `acknowledge` is inside the gap. With `--ack before-work` the acknowledgement moves to the top; with `--crash after-save` the worker halts exactly in the gap. The key is built from the order, never from the delivery.

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/ackgap/PaymentWorker.java#handle -->
```java
DeliverCallback onMessage = (consumerTag, delivery) -> {
    PaymentRequest payment = EventJson.fromBytes(delivery.getBody());
    long deliveryTag = delivery.getEnvelope().getDeliveryTag();
    Log.info(name, "received " + payment.eventId() + " (" + payment.orderId() + "), redelivered="
            + delivery.getEnvelope().isRedeliver());
    if (ackOrder == AckOrder.BEFORE_WORK) {
        acknowledge(channel, deliveryTag, name, payment);
        if (crash == CrashPoint.AFTER_ACK) {
            halt(name, "right after the ack, before any work");
        }
    }
    String key = useKey ? "pay-" + payment.orderId() : null;  // the order's identity: the same on every delivery
    Log.info(name, "charging " + payment.orderId() + " " + payment.amountText()
            + (key == null ? " (no idempotency key)" : " (idempotency key " + key + ")"));
    Charge charge = provider.charge(payment.orderId(), payment.amountCents(), key, chargeMillis);
    store.markPaid(payment.orderId(), charge.id());
    if (crash == CrashPoint.AFTER_SAVE) {
        halt(name, "after the result was saved, before the ack");
    }
    if (ackOrder == AckOrder.AFTER_WORK) {
        acknowledge(channel, deliveryTag, name, payment);
    }
    if (limit > 0 && handled.incrementAndGet() >= limit) {
        stopped.countDown();
    }
};
```
<!-- /snippet -->

**Ignore these for now:** `deliveryTag` is the number RabbitMQ gave *this delivery on this channel*. It is what `basicAck` needs, and it is not the message's identity: a redelivery gets a new one, so it can never be a deduplication key.

**4. The acknowledgement.**

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/ackgap/PaymentWorker.java#ack -->
```java
private static void acknowledge(Channel channel, long deliveryTag, String name, PaymentRequest payment) throws IOException {
    channel.basicAck(deliveryTag, false);
    Log.info(name, "acknowledged " + payment.eventId());
}
```
<!-- /snippet -->

**5. The provider.** Without a key the provider charges every time it is asked. With a key it looks for it first. The fake keeps the key for ever; a real provider usually does not.

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/ackgap/CardProvider.java#charge -->
```java
synchronized Charge charge(String orderId, long amountCents, String idempotencyKey, long latencyMillis) {
    sleep(latencyMillis);  // the network call to the provider
    List<Charge> existing = all();
    if (idempotencyKey != null) {
        for (Charge earlier : existing) {
            if (idempotencyKey.equals(earlier.idempotencyKey())) {
                Log.info("card-provider", "key " + idempotencyKey + " was already used: returning "
                        + earlier.id() + ", no new charge");
                return new Charge(earlier.id(), earlier.orderId(), earlier.amountCents(), idempotencyKey, true);
            }
        }
    }
    Charge charge = new Charge(String.format("ch_%04d", existing.size() + 1), orderId, amountCents, idempotencyKey, false);
    append(charge);
    Log.info("card-provider", "charged " + orderId + " " + Money.text(amountCents) + " -> " + charge.id());
    return charge;
}
```
<!-- /snippet -->

**6. The worker's own save.** It runs on every delivery, which is why the store shows two lines in experiment 3.

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/ackgap/PaymentStore.java#save -->
```java
synchronized void markPaid(String orderId, String chargeId) {
    try {
        Files.createDirectories(file.getParent());
        Files.writeString(file, orderId + "|PAID|" + chargeId + System.lineSeparator(),
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    } catch (IOException e) {
        throw new UncheckedIOException(e);
    }
    Log.info("payment-store", "saved: " + orderId + " PAID by " + chargeId);
}
```
<!-- /snippet -->

**7. The crash.** What a killed process looks like to the broker: no ack, no `channel.close()`, no `connection.close()`.

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/ackgap/PaymentWorker.java#halt -->
```java
/** What a killed process looks like to the broker: no ack, no channel.close(), no connection.close(). */
private static void halt(String name, String where) {
    Log.info(name, "crashing " + where + ": the JVM halts now, with no clean shutdown");
    System.out.flush();
    Runtime.getRuntime().halt(1);
}
```
<!-- /snippet -->

**8. The switches.** Three options of `work` make the three experiments:

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/ackgap/App.java#commands -->
```java
switch (args[0]) {
    case "setup" -> Setup.run();
    case "publish" -> Publisher.publish(options.number("count", 1), options.number("first", 1));
    case "work" -> PaymentWorker.run(
            options.text("name", "payment-worker"),
            AckOrder.parse(options.text("ack", "after-work")),
            CrashPoint.parse(options.text("crash", "none")),
            options.text("idempotency-key", "off").equalsIgnoreCase("on"),
            options.number("charge-ms", 2_000),
            options.number("limit", 0));
    case "ledger" -> Ledger.print();
    case "reset" -> Topology.reset();
```
<!-- /snippet -->

**9. The tests.** They need no broker. They pin the behaviour of the provider: without a key, a repeated charge is a second charge; with the same key, it is the first one.

<!-- snippet: src/test/java/com/fromdevtodev/rabbitmq/ackgap/AckGapTest.java#test -->
```java
@Test
void withoutAKeyTheSameOrderIsChargedTwice(@TempDir Path dir) {
    CardProvider provider = new CardProvider(dir);
    provider.charge("ord_1001", 4_990, null, 0);
    provider.charge("ord_1001", 4_990, null, 0);  // the redelivery: the same work, run again
    assertEquals(2, provider.chargesFor("ord_1001"));
}

@Test
void withTheSameKeyTheSecondCallReturnsTheFirstCharge(@TempDir Path dir) {
    CardProvider provider = new CardProvider(dir);
    Charge first = provider.charge("ord_1001", 4_990, "pay-ord_1001", 0);
    Charge second = provider.charge("ord_1001", 4_990, "pay-ord_1001", 0);
    assertFalse(first.replayed());
    assertTrue(second.replayed());
    assertEquals(first.id(), second.id());
    assertEquals(1, provider.chargesFor("ord_1001"));
}
```
<!-- /snippet -->

```bash
./run.sh test
```

## Try it yourself

1. **Apply the rule.** In `PaymentWorker`, change the key to a random one: `"pay-" + UUID.randomUUID()`. Run `./run.sh experiment3` again. Predict the charges first.
   <details><summary>Answer</summary>Two. It is arithmetic, not a measurement: each delivery sends a different key, so the provider sees a new request each time. A key only protects when it is the same on every delivery of the same order. (A delivery tag would not work either: a redelivery is a new delivery, with a new tag.)</details>
2. **Guard the store.** Make `markPaid` do nothing when the order already has a `PAID` line. What changes in experiment 3, and what is still wrong?
   <details><summary>Answer</summary>The store ends with one line. But "look, then write" is not one atomic step: two overlapping consumers can both look before either writes. Closing that needs the check and the change to commit together, in one database transaction. That is the next episode.</details>
3. **Several messages.** Publish three messages with `./run.sh app publish --count 3`, then run worker one with `--crash after-save` and worker two with `--limit 3`. How many lines does the ledger hold?
   <details><summary>Answer</summary>Four: three orders, and one of them charged twice. It is arithmetic, and it does not depend on the order in which the broker redelivers.</details>
4. **The unknown outcome.** The call to the provider times out. Was the card charged? What should the worker do?
   <details><summary>Answer</summary>You do not know. A timeout is not a failure. If the provider supports keys, ask again with the same key and you get the first answer back, whatever happened. Without a key there is nothing safe to do except check the provider's records.</details>

## Where it fits

Acknowledge **after** the work when losing a message would cost money or trust, the effect can be made safe to repeat, and you can tell a repeat from a new request, for example with a key. Acknowledging first is fine for work you can afford to lose, like a reading that the next one replaces. Do not rely on an effect that has no key and no way to be checked, and never use the `redelivered` flag as your only guard: it is a hint, and a message that arrives with it false can still repeat work.

## Things that surprise people

- **The broker looks healthy.** In experiment 1 the final counters are `ready 0`, `unacked 0`. Nothing in RabbitMQ reports the duplicate.
- **`finally { ack(); }` is not the answer.** It acknowledges a job that failed and discards it, which is the loss of experiment 2 with extra steps.
- **A confirm is not an ack.** Publisher confirms tell the *publisher* that RabbitMQ took its message. They are independent of consumer acknowledgements and do not close this gap.
- **Troubleshooting.** If `./run.sh` says the ports are busy, another episode's RabbitMQ is running: run `./run.sh down` in that folder. If the ledger is not empty at the start of an experiment, run `./run.sh reset`.

## Summary

- The ack gap is the window between the work and the ack. A crash inside it means a redelivery, and the work runs twice.
- Moving the ack up does not close the gap: it trades a duplicate for a loss.
- Make the work safe to repeat, with the same key on every delivery, and remember what the key leaves unprotected.

**Next episode:** idempotent consumers: how to make a repeated delivery harmless in your own database, even when no provider key can help.

## What this project does not cover

- Idempotent consumers in your own database (deduplication marker and change in one transaction): the next episode.
- Publisher confirms, retries and dead-letter queues: their own episodes.
- Real payment providers: the fake keeps its key for ever and is not safe for two calls at the same moment.
- Exactly-once processing. There is no such guarantee here, and none is claimed.
- Production concerns: security, configuration, metrics and monitoring.
