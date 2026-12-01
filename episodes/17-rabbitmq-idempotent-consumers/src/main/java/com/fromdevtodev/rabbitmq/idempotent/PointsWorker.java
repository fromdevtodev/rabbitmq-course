package com.fromdevtodev.rabbitmq.idempotent;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DeliverCallback;
import java.io.IOException;
import java.sql.SQLException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The consumer, {@code points-worker}: for every order event it adds loyalty points to the customer's balance in PostgreSQL and then
 * acknowledges the message. Which version of the database logic runs is the {@code --mode}; where the demo kills it is {@code --crash}.
 *
 * <p>Two settings here belong to other episodes: the manual acknowledgement mode is episode 8, and {@code basicQos(1)} (one message at a
 * time, so the queue's counters are easy to read) is prefetch, episode 10.
 */
final class PointsWorker {
    private PointsWorker() { }

    /** Works until Ctrl+C, or until it has handled {@code limit} deliveries ({@code <= 0}: no limit). */
    static void run(String name, Mode mode, Crash crash, long workMillis, long limit)
            throws IOException, TimeoutException, InterruptedException, SQLException {
        CountDownLatch stopped = new CountDownLatch(1);
        AtomicLong handled = new AtomicLong();
        try (Connection connection = Topology.connect(name);
             Channel channel = connection.createChannel();
             java.sql.Connection db = Database.open()) {
            Topology.declare(channel);
            channel.basicQos(1);
            // region readme:worker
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
            // endregion
            Log.info(name, "waiting for messages on '" + Topology.QUEUE + "', mode " + mode.name().toLowerCase().replace('_', '-')
                    + ", crash " + crash.name().toLowerCase().replace('_', '-') + " (Ctrl+C to stop)");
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
