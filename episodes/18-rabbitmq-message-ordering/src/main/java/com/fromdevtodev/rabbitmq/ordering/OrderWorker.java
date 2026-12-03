package com.fromdevtodev.rabbitmq.ordering;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DeliverCallback;
import java.io.IOException;
import java.sql.SQLException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The consumer, {@code worker}: for every event of an order it writes the new status in PostgreSQL and then acknowledges the message.
 * What it does with an event that cannot be applied depends on the {@code --mode}: {@link Mode#NAIVE} applies everything,
 * {@link Mode#CHECKED} runs the sequence number check and sends an event that came too soon to the retry queue.
 *
 * <p>Two demo hooks, neither part of the pattern: {@code --flaky paid} makes the FIRST attempt at a paid event fail (the payment
 * provider times out), and {@code --paid-ms} makes handling a paid event slower than handling a cancellation (it calls the provider).
 *
 * <p>Settings that belong to other episodes: the manual acknowledgement mode (episode 8), {@code basicQos(1)}, one message at a time
 * (prefetch, episode 10), the dead-letter and TTL arguments of the queues (episodes 13 and 14), the attempt count from the
 * {@code x-death} header and the parking queue (episode 15).
 */
final class OrderWorker {
    /** After this many attempts an event that still cannot be applied goes to the parking queue. */
    static final int MAX_ATTEMPTS = 3;

    private OrderWorker() { }

    /** Works until Ctrl+C, or until it has handled {@code limit} deliveries ({@code <= 0}: no limit). */
    static void run(String name, Mode mode, String flaky, long workMillis, long paidMillis, long limit)
            throws IOException, TimeoutException, InterruptedException, SQLException {
        CountDownLatch stopped = new CountDownLatch(1);
        AtomicLong handled = new AtomicLong();
        try (Connection connection = Topology.connect(name);
             Channel channel = connection.createChannel();
             java.sql.Connection db = Database.open()) {
            Topology.require(channel);
            channel.basicQos(1);
            channel.confirmSelect();                                     // only the parking write waits for a confirm
            // region readme:worker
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
            // endregion
            Log.info(name, "waiting for messages on '" + Topology.QUEUE + "', mode " + mode.label()
                    + (flaky.equals("none") ? "" : ", flaky " + flaky) + " (Ctrl+C to stop)");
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
