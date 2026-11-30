package com.fromdevtodev.rabbitmq.retries;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DeliverCallback;
import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The consumer, {@code email-worker}: it takes one message at a time, asks the fake provider to "send" the confirmation email and
 * then answers RabbitMQ according to the retry policy: acknowledge, reject without requeue (the topology sends the message to the
 * retry queue), or park it and acknowledge.
 *
 * <p>Settings that belong to other episodes and are not explained here: the manual acknowledgement mode (episode 8),
 * {@code basicQos(1)}, one message at a time (prefetch, episode 10), the dead-letter and TTL arguments of the queues (episodes 13 and
 * 14) and {@code confirmSelect}, which the parking write waits on (publisher confirms, episode 12).
 */
final class EmailWorker {
    private EmailWorker() { }

    /** Works until Ctrl+C, or until it has received {@code maxDeliveries} deliveries ({@code <= 0}: no limit). */
    static void run(String name, Rules.Policy policy, MailProvider provider, long workMillis, long maxDeliveries)
            throws IOException, TimeoutException, InterruptedException {
        CountDownLatch stopped = new CountDownLatch(1);
        AtomicLong deliveries = new AtomicLong();
        try (Connection connection = Topology.connect(name);
             Channel channel = connection.createChannel()) {
            Topology.declare(channel);
            channel.basicQos(1);
            channel.confirmSelect();
            // region readme:worker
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
            // endregion
            Log.info(name, "waiting for messages on '" + Topology.QUEUE + "', max attempts: "
                    + (policy.unbounded() ? "no limit" : policy.maxAttempts()) + ", retry invalid orders: " + policy.retryInvalid()
                    + " (Ctrl+C to stop)");
            stopped.await();
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(Math.max(0, millis));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
