# 15 — Bounded retries: park the message and raise an alert

**Level:** Engineer  
**Episode:** Bounded retries: park the message and raise an alert  
**Language:** English  
**Code:** Java 21 · Maven · RabbitMQ Java client · Docker Compose  
**Requires:** [14 — Delayed retries with TTL](../14-rabbitmq-delayed-retry-ttl/README.md)  
**Reading time:** about 14 minutes, plus the experiments

## YouTube

https://www.youtube.com/watch?v=BYMGOhpvouo

This README is the **written version of the lesson**. It tells the same story as the video, with more room for the reasoning and for the code. You can read it before the video, after it, or instead of it. Everything it describes can be run on your machine with `./run.sh`.

> **The one sentence of this episode**
>
> **Count the attempts, and when the limit is reached move the message to a dead-letter queue and alert someone.**

> **Learning-project disclaimer:** nothing here sends a real email. The worker pauses and logs the email, and the mail provider is a fake that answers when you tell it to fail. The terminal demos in the video run this project against a real RabbitMQ. The code is illustrative, not production-ready (see [What this project does not cover](#what-this-project-does-not-cover)).

## Learning objectives

After this episode you should be able to:

- Define **attempt count**, **parking queue** and **retry policy**.
- Say where the attempt count lives, and why it must not live in the worker.
- Explain why the worker parks the message *before* it acknowledges the original.
- Write a retry policy as three answers: how many attempts, which failures are retried, who is told.
- Tell a permanent failure from a transient one, and say what the policy does with each.
- Read the code of the three experiments and point at the line that counts, the line that parks and the line that alerts.

## Contents

1. [The problem: a queue that looks healthy](#the-problem-a-queue-that-looks-healthy)
2. [The vocabulary](#the-vocabulary)
3. [Experiment 1: no limit](#experiment-1-no-limit)
4. [Where the count lives](#where-the-count-lives)
5. [Experiment 2: a limit of three](#experiment-2-a-limit-of-three)
6. [The retry policy](#the-retry-policy)
7. [Experiment 3: the finished policy](#experiment-3-the-finished-policy)
8. [One belief, and the rule](#one-belief-and-the-rule)
9. [Read the code](#read-the-code)
10. [Try it yourself](#try-it-yourself), [where it fits](#where-it-fits), [things that surprise people](#things-that-surprise-people), [summary](#summary) and [what this project does not cover](#what-this-project-does-not-cover)

| Video scene | Where it is in this README |
|---|---|
| Cold open, "Every light is green" | [The problem](#the-problem-a-queue-that-looks-healthy) |
| "Count, then park", "The loop you already have" | [The vocabulary](#the-vocabulary) |
| Board and demo "Retries that never end" | [Experiment 1](#experiment-1-no-limit) |
| "The count is written on the message", "Who keeps the count?" | [Where the count lives](#where-the-count-lives) |
| Challenge "What happens at the limit?", board and demo "Park after three", "Park first, acknowledge second" | [Experiment 2](#experiment-2-a-limit-of-three) |
| "A retry policy answers three questions", "The whole policy is one function" | [The retry policy](#the-retry-policy) |
| Board and demo "The finished policy" | [Experiment 3](#experiment-3-the-finished-policy) |
| "A parking queue is not a solution" | [One belief, and the rule](#one-belief-and-the-rule) |
| Challenge "An address the provider will not accept", "When it fits" | [Try it yourself](#try-it-yourself) and [Where it fits](#where-it-fits) |
| Recap | [Summary](#summary) |

## The problem: a queue that looks healthy

In the previous episode a failed message went to a **retry queue**, waited two seconds, and came back to the work queue. That gives a failure a delay. It does not give it an end.

Take the order `evt_0002`. It has no email address, so the email worker can never send its confirmation. The worker rejects it, the message waits two seconds in the retry queue, comes back, and is rejected again. Nothing in the loop ever changes the outcome.

```mermaid
flowchart LR
    Q[notifications.email<br/>work queue] -->|deliver| W[email-worker]
    W -->|nack, requeue = false| R[notifications.email.retry<br/>holds it 2 seconds]
    R -->|back after 2 seconds| Q
```

Look at the queues while this runs: the work queue shows nothing ready, a worker is connected, no message is stuck and nothing is growing. Every light is green, and one message goes round and round for as long as the worker runs. Nobody is told.

## The vocabulary

Three terms, each tied to a place in the project.

- **Attempt count.** The number of the delivery the worker is handling now: 1 for the first one, 2 for the second. It is not kept by the worker. It is read from the message, in `XDeath.failures`, and it is the number of earlier rejections plus one.
- **Parking queue.** An ordinary queue, `notifications.email.parking`, where the worker puts a message it gives up on, so that a person can read it later. It is declared in `Topology.declare` and written to by `Parking.park`.
- **Retry policy.** The written answer to three questions: how many attempts does a message get, which failures are retried at all, and who is told when a message is parked. The first two are the function `Rules.decide`; the third is `ParkingWatcher`.

## Experiment 1: no limit

**Predict first.** A worker retries every failure and has no limit. Three orders are published and the second has no email address. What will the queues show after a minute?

```text
./run.sh up
./run.sh experiment1
```

<details>
<summary>The raw commands behind <code>experiment1</code></summary>

```text
mvn -q exec:java -Dexec.args="reset"
mvn -q exec:java -Dexec.args="setup"
mvn -q exec:java -Dexec.args="publish --first 1 --count 3 --bad 2"
mvn -q exec:java -Dexec.args="work --max-attempts 0 --retry-invalid true --work-ms 1500"
```

`--max-attempts 0` means no limit. `--retry-invalid true` means that an order with no email address is retried like any other failure: the naive "retry everything".
</details>

**What you see.** The log, abridged (illustrative timestamps; the lines are the project's log format):

```text
12:00:01.120 [order-service] published evt_0001 (ord_1041)
12:00:01.131 [order-service] published evt_0002 (ord_1042), without an email address
12:00:01.139 [order-service] published evt_0003 (ord_1043)
12:00:02.410 [email-worker] received evt_0001 (ord_1041), attempt 1, earlier failures: 0
12:00:03.915 [email-worker] sent the email for ord_1041 and acknowledged evt_0001
12:00:03.930 [email-worker] received evt_0002 (ord_1042), attempt 1, earlier failures: 0
12:00:05.436 [email-worker] the order has no email address: nack evt_0002, requeue=false, it goes to the retry queue
12:00:05.450 [email-worker] received evt_0003 (ord_1043), attempt 1, earlier failures: 0
...
12:00:07.470 [email-worker] received evt_0002 (ord_1042), attempt 2, earlier failures: 1
12:00:09.480 [email-worker] received evt_0002 (ord_1042), attempt 3, earlier failures: 2
```

Between the attempts the counters read `work 0 ready, 0 unacknowledged · retry 1 · parking 0 · 1 consumer`, and the total number of messages in the system stays at one.

**Why.** Each rejection dead-letters the message to the retry queue, and each expiry sends it back. The order has no email address on every lap, so every lap ends the same way. The delay changes how often it comes back, not whether it does. The loop has no exit, and nothing in RabbitMQ gives up on a message by itself: a classic queue has no built-in retry limit.

**Verdict.** With no limit, `evt_0002` comes back every few seconds for as long as the worker runs, while the work queue keeps looking empty. Healthy-looking queues are not evidence that nothing is wrong.

## Where the count lives

To stop the loop, something has to count. The worker already prints "earlier failures", and that number grows by one on each lap. It does not come from the worker.

Every time RabbitMQ dead-letters a message, it records it in a header called `x-death`: an array with one entry per queue and reason, and for each entry a `count`. After two rejections from the work queue, the message carries this:

```text
x-death = [ { queue: notifications.email.retry, reason: expired,  count: 2 },
            { queue: notifications.email,       reason: rejected, count: 2 } ]
```

The entry for the work queue with the reason `rejected` is how many times a worker gave up on this message, whichever worker it was. The attempt count is that number plus one.

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/retries/XDeath.java#xdeath -->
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

Why not keep the count in the worker, as episode 9 did with a map in memory? Because that count lives in one process. A restart erases it, and a second worker starts from zero. The count on the message travels with the message, so every worker sees the same number and any worker can enforce the limit.

## Experiment 2: a limit of three

**Predict first.** At attempt three the worker must give up on the message. It has two things to do: put a copy in the parking queue, and acknowledge the original. In which order? What does a crash between the two steps cost in each order?

```text
./run.sh experiment2
```

<details>
<summary>The raw commands behind <code>experiment2</code></summary>

```text
mvn -q exec:java -Dexec.args="reset"
mvn -q exec:java -Dexec.args="setup"
mvn -q exec:java -Dexec.args="publish --first 1 --count 3 --bad 2"
mvn -q exec:java -Dexec.args="work --max-attempts 3 --retry-invalid true --work-ms 1500"
```
</details>

**What you see.** `evt_0002` is received at attempt 1, 2 and 3 (earlier failures 0, 1 and 2). At attempt 3 the worker does not reject it, it parks it (illustrative timestamps):

```text
12:00:09.480 [email-worker] received evt_0002 (ord_1042), attempt 3, earlier failures: 2
12:00:10.990 [email-worker] retries exhausted at attempt 3 of 3: the order has no email address: parked evt_0002 in notifications.email.parking and acknowledged it
```

The counters end at `work 0 · retry 0 · parking 1`, and five seconds later `evt_0002` has still been received exactly three times.

**Why.** The order matters. If the worker acknowledged first and died before parking, the message would be gone: acknowledged, and never parked. If it parks first, waits for the broker to confirm the write, and only then acknowledges, a crash in between leaves the original in the work queue, so at worst the message is parked twice, never zero times. A message that is *rejected* at the limit is not an option either: rejection sends it to the retry queue and the loop starts again.

**Verdict.** The limit holds, and the message did not vanish: it stopped, in a queue where a person can read it.

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/retries/Parking.java#park -->
```java
static void park(Channel channel, Delivery delivery, String because, int attempt) throws IOException {
    Map<String, Object> headers = new HashMap<>();
    headers.put("x-parked-reason", because);
    headers.put("x-parked-attempt", attempt);
    headers.put("x-parked-from", Topology.QUEUE);
    AMQP.BasicProperties properties = new AMQP.BasicProperties.Builder()
            .contentType(delivery.getProperties().getContentType())
            .messageId(delivery.getProperties().getMessageId())
            .deliveryMode(2)
            .headers(headers)
            .build();
    // The default exchange routes by queue name: the routing key IS the name of the parking queue.
    channel.basicPublish("", Topology.PARKING_QUEUE, properties, delivery.getBody());
    try {
        channel.waitForConfirmsOrDie(5_000);
    } catch (InterruptedException | TimeoutException e) {
        throw new IOException("the parking write was not confirmed: " + e, e);
    }
}
```
<!-- /snippet -->

## The retry policy

What the worker does at the limit is one of three answers a **retry policy** gives:

1. **How many attempts does a message get?** The limit you just saw.
2. **Which failures are retried at all?** An order with no email address fails the same way every time. That is a **permanent failure**: no attempt can fix it, so every retry only adds two seconds of waiting. A provider that answers 503 may be back in a moment. That is a **transient failure**: it may pass.
3. **Who is told when a message is parked?** A parking queue nobody reads is only a slower way to lose a message.

The first two answers are one function, with no broker in it, so it can be read and tested alone:

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/retries/Rules.java#decide -->
```java
/** One answer per failure and attempt. {@code attempt} is 1 for the first delivery. */
static Outcome decide(Failure failure, int attempt, Policy policy) {
    if (failure == Failure.NONE) {
        return Outcome.ACK;                                       // the work is done: acknowledge
    }
    if (failure.permanent() && !policy.retryInvalid()) {
        return Outcome.PARK;                                      // trying again changes nothing: park it now
    }
    return policy.exhausted(attempt)
            ? Outcome.PARK                                        // the limit is reached: park it
            : Outcome.RETRY;                                      // another attempt, after the retry delay
}
```
<!-- /snippet -->

Note that a success is acknowledged on any attempt, even the last: a failure that passed costs nothing. You can ask the policy questions without a broker:

```text
./run.sh app explain --failure invalid-order --attempt 1 --max-attempts 3 --retry-invalid false
./run.sh app explain --failure provider-down --attempt 3 --max-attempts 3
```

The first answers PARK at once; the second answers PARK because attempt 3 of 3 is the limit.

The third answer is the alert. In this project it is one small function and a loop that looks at the parking queue:

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/retries/ParkingWatcher.java#alert -->
```java
/** Alert when there are more parked messages than the last time we looked: a person has something new to read. */
static boolean shouldAlert(long parked, long alertedAbout) {
    return parked > alertedAbout;
}
```
<!-- /snippet -->

The watcher only prints one `ALERT` line. In a real system that line is a page, a chat message or a metric with a rule on it.

## Experiment 3: the finished policy

**Predict first.** Four orders. `evt_0002` has no email address. `evt_0004` is fine, but the provider fails its first two attempts. The policy: three attempts, and an invalid order is not retried. How many messages end up parked, and how many alerts are raised?

```text
./run.sh experiment3
```

<details>
<summary>The raw commands behind <code>experiment3</code></summary>

```text
mvn -q exec:java -Dexec.args="reset"
mvn -q exec:java -Dexec.args="setup"
mvn -q exec:java -Dexec.args="publish --first 1 --count 4 --bad 2"
mvn -q exec:java -Dexec.args="watch-parking --interval-ms 500"      # in a second terminal
mvn -q exec:java -Dexec.args="work --max-attempts 3 --retry-invalid false --provider-fails evt_0004=2 --work-ms 2500"
```
</details>

**What you see.**

- `evt_0002`: attempt 1, parked at once with the reason `not retried: the order has no email address`, and the watcher prints one `ALERT` line.
- `evt_0003`: acknowledged. The parked message held nothing up.
- `evt_0004`: attempt 1 and attempt 2 fail with a 503 and go to the retry queue; at attempt 3 the provider answers, the email is "sent" and the message is acknowledged. No alert.
- Final counters: `work 0 · retry 0 · parking 1`, and exactly one `ALERT` line.

**Why.** The two failures are different kinds. The missing address is permanent, so the policy gives it no retries. The 503 is transient, so it gets its attempts, and it passes on the third. One alert was raised, and it was the right one.

## One belief, and the rule

A common belief: *"Once failed messages land in a queue of their own, they are handled."* A queue is only a place. Nothing reads it, and nothing says it is filling up. A parked message that nobody sees is only a slower way to lose it, which is why the policy ends with a watcher and not with a queue.

**The rule:** count the attempts, and when the limit is reached move the message to a dead-letter queue and alert someone.

What the rule does **not** promise: that the parked message is *handled* (a person still has to decide), that the email was not sent twice (a retry can repeat an effect: that is episode 17), or that the parking write is atomic with the acknowledgement of the original (it is not; the order of the two steps is what keeps the message safe).

## Read the code

| Class | Role |
|---|---|
| `App` | Entry point: `setup`, `publish`, `work`, `watch-parking`, `explain`, `reset` |
| `Topology` | The exchanges and the three queues (work, retry, parking) |
| `Publisher` | The order service: publishes the orders |
| `EmailWorker` | The consumer: reads the count, asks the provider, answers RabbitMQ |
| `XDeath` | Reads the attempt count from the message |
| `Rules` | The retry policy as one function |
| `Parking` | Parks a message, with the reason in its headers |
| `ParkingWatcher` | The alert |
| `MailProvider`, `OrderEvent`, `EventJson`, `Args`, `Log`, `Setup` | Small supporting pieces; you can skip them |

Follow the execution of one message.

**1. The topology.** The work queue names a dead-letter exchange; the retry queue holds a message for two seconds and dead-letters it back through `orders`; the parking queue is an ordinary queue with nothing bound to it.

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/retries/Topology.java#topology -->
```java
static void declare(Channel channel) throws IOException {
    channel.exchangeDeclare(EXCHANGE, BuiltinExchangeType.DIRECT, true);
    channel.exchangeDeclare(RETRY_EXCHANGE, BuiltinExchangeType.DIRECT, true);

    // the work queue: a message the worker rejects without requeue is dead-lettered to the retry exchange
    channel.queueDeclare(QUEUE, true, false, false,
            Map.of("x-queue-type", "classic", "x-dead-letter-exchange", RETRY_EXCHANGE));
    channel.queueBind(QUEUE, EXCHANGE, ROUTING_KEY);

    // the retry queue: it holds a message for two seconds, then dead-letters it back to the work queue through `orders`
    channel.queueDeclare(RETRY_QUEUE, true, false, false,
            Map.of("x-queue-type", "classic", "x-message-ttl", RETRY_DELAY_MS, "x-dead-letter-exchange", EXCHANGE));
    channel.queueBind(RETRY_QUEUE, RETRY_EXCHANGE, ROUTING_KEY);

    // the parking queue: an ordinary queue; the worker publishes to it, and a person looks at it
    channel.queueDeclare(PARKING_QUEUE, true, false, false, Map.of("x-queue-type", "classic"));
}
```
<!-- /snippet -->

> **Ignore these for now.** The durable flags (episode 11), the dead-letter and TTL arguments (episodes 13 and 14) and `confirmSelect` in the worker (publisher confirms, episode 12) are not explained here. Manual acknowledgement is episode 8 and `basicQos(1)` is prefetch, episode 10.

**2. The worker.** One delivery: read the count, do the work, ask the policy, answer RabbitMQ.

<!-- snippet: src/main/java/com/fromdevtodev/rabbitmq/retries/EmailWorker.java#worker -->
```java
DeliverCallback onMessage = (consumerTag, delivery) -> {
    OrderEvent order = EventJson.fromBytes(delivery.getBody());
    long deliveryTag = delivery.getEnvelope().getDeliveryTag();
    int failedBefore = XDeath.failures(delivery.getProperties().getHeaders(), Topology.QUEUE);
    int attempt = failedBefore + 1;                          // the count comes from the message, not from this worker
    Log.info(name, "received " + order.eventId() + " (" + order.orderId() + "), attempt " + attempt
            + ", earlier failures: " + failedBefore);
    sleep(workMillis);                                       // "sending the email"

    Rules.Failure failure = provider.send(order, attempt);
    switch (Rules.decide(failure, attempt, policy)) {
        case ACK -> {
            channel.basicAck(deliveryTag, false);
            Log.info(name, "sent the email for " + order.orderId() + " and acknowledged " + order.eventId());
        }
        case RETRY -> {
            Log.info(name, failure.reason() + ": nack " + order.eventId() + ", requeue=false, it goes to the retry queue");
            channel.basicNack(deliveryTag, false, false);
        }
        case PARK -> {
            String because = Rules.parkedBecause(failure, attempt, policy);
            Parking.park(channel, delivery, because, attempt);   // park first ...
            channel.basicAck(deliveryTag, false);                // ... acknowledge second
            Log.info(name, because + ": parked " + order.eventId() + " in " + Topology.PARKING_QUEUE
                    + " and acknowledged it");
        }
    }
    if (maxDeliveries > 0 && deliveries.incrementAndGet() >= maxDeliveries) {
        stopped.countDown();
    }
};
channel.basicConsume(Topology.QUEUE, false, onMessage, consumerTag -> stopped.countDown());
```
<!-- /snippet -->

The `switch` is the whole worker-side policy: three outcomes, three answers to RabbitMQ. Everything about *when* is in `Rules.decide`, shown above.

**3. Parking and the alert.** `Parking.park` and `ParkingWatcher.shouldAlert` are shown above. The parked copy carries `x-parked-reason`, `x-parked-attempt` and `x-parked-from` headers, so that whoever opens the parking queue can read why the message is there.

**4. The tests.** The policy needs no broker, so it is tested on its own:

<!-- snippet: src/test/java/com/fromdevtodev/rabbitmq/retries/BoundedRetriesTest.java#test -->
```java
@Test
void aFailureIsRetriedUntilTheLimitAndThenParked() {
    assertEquals(Rules.Outcome.RETRY, Rules.decide(Rules.Failure.INVALID_ORDER, 1, THREE));
    assertEquals(Rules.Outcome.RETRY, Rules.decide(Rules.Failure.INVALID_ORDER, 2, THREE));
    assertEquals(Rules.Outcome.PARK, Rules.decide(Rules.Failure.INVALID_ORDER, 3, THREE));
}

@Test
void withoutALimitTheMessageIsNeverParked() {
    for (int attempt = 1; attempt <= 1_000; attempt++) {
        assertEquals(Rules.Outcome.RETRY, Rules.decide(Rules.Failure.INVALID_ORDER, attempt, NO_LIMIT));
    }
}

@Test
void aPermanentFailureIsParkedAtOnceWhenInvalidOrdersAreNotRetried() {
    assertEquals(Rules.Outcome.PARK, Rules.decide(Rules.Failure.INVALID_ORDER, 1, THREE_NO_INVALID_RETRY));
    assertEquals(Rules.Outcome.RETRY, Rules.decide(Rules.Failure.PROVIDER_DOWN, 1, THREE_NO_INVALID_RETRY));
    assertEquals(Rules.Outcome.RETRY, Rules.decide(Rules.Failure.PROVIDER_DOWN, 2, THREE_NO_INVALID_RETRY));
}

@Test
void aSuccessIsAcknowledgedWhateverTheAttempt() {
    assertEquals(Rules.Outcome.ACK, Rules.decide(Rules.Failure.NONE, 1, THREE));
    assertEquals(Rules.Outcome.ACK, Rules.decide(Rules.Failure.NONE, 3, THREE));   // a failure that passed on the last attempt
}
```
<!-- /snippet -->

Run them with `./run.sh test` (no broker needed).

## Try it yourself

1. **Apply the rule.** The provider answers that an email address is invalid, and the policy gives every message three attempts. What should the worker do? *Answer:* park it at once. The provider said it will never accept the address, so no attempt can fix it; retrying only delays the parking. In this project that is a permanent failure with `--retry-invalid false`.
2. **Change the limit.** Run `./run.sh up`, then `./run.sh app reset`, `./run.sh app setup`, `./run.sh app publish --first 1 --count 3 --bad 2` and `./run.sh app work --max-attempts 5 --retry-invalid true`, and stop the worker with Ctrl+C after about 20 seconds. Predict how many times `evt_0002` is received. *Answer:* five. It is arithmetic, not a measurement: the message is parked at the delivery whose number equals the limit.
3. **Break the order.** In `EmailWorker`, swap the `Parking.park` and `basicAck` lines. With no crash, nothing changes in the output. What have you lost? *Answer:* the guarantee. If the worker dies between the two lines, the message was acknowledged and never parked, so it is gone.
4. **The next failure.** The worker fails *after* the email has left, before it acknowledges. What does the next attempt do? *Answer:* it sends the email again. A retry can repeat an effect; handling that is the subject of episode 17, and what happens when the worker dies between the work and the acknowledgement is episode 16.

## Where it fits

A bounded policy fits when the failure may pass, when a person can read the parked message and decide, and when the parking queue has an alert that someone answers. Do not retry a permanent failure, and do not leave the parking queue without an alert.

## Things that surprise people

- **The count includes only rejections from the work queue.** A message that someone republishes by hand is a new message and starts again at attempt 1.
- **"Attempt 3 of 3" parks even a message that would have passed.** A *success* on the last attempt is acknowledged, but a failure on it is parked: the limit is on deliveries, not on hope.
- **A message can be parked twice.** If the worker dies after parking and before acknowledging, the original comes back and is parked again. Park first and acknowledge second prefers a duplicate to a loss.
- **The alert fires once per new parked message, not once per queue.** If nobody reads the parking queue, the count stays the same and the watcher stays quiet. A real alert would also fire on age or depth.
- **Troubleshooting.** If an experiment starts with messages already in the queues, run `./run.sh reset`. If the ports are in use, another episode's RabbitMQ is running: run `./run.sh down` in that episode's folder.

## Summary

- The retry queue gives a failure a delay, not an end: count the attempts on the message.
- At the limit, park the message first and acknowledge the original second.
- A retry policy is three answers (how many attempts, which failures, who is told); a parking queue nobody watches is not a solution.

**Next episode:** [16 — The ack gap](../16-rabbitmq-ack-gap/README.md): what happens when the consumer dies after the work is done but before the ack.

## What this project does not cover

- Quorum queues and their delivery limit; at-least-once dead-lettering and how to configure it.
- Putting a parked message back (replay), and dead-letter cycles.
- A retry delay that grows (backoff and jitter): the delay here is a fixed two seconds.
- Several workers and message ordering.
- Real alerting infrastructure: the watcher prints one line.
- Making a retry safe to repeat: that is the idempotent consumer, episode 17.
