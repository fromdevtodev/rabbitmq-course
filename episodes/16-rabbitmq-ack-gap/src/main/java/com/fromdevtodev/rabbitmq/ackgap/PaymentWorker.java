package com.fromdevtodev.rabbitmq.ackgap;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DeliverCallback;
import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The payment worker: it takes one message of {@code payments.charge} at a time, charges the card at the pretend provider,
 * saves the result and acknowledges. Three choices make the demos:
 *
 * <ul>
 *   <li>{@link AckOrder}: the acknowledgement goes after the work, or before it;</li>
 *   <li>{@link CrashPoint}: where, if anywhere, the worker dies;</li>
 *   <li>the idempotency key: whether the charge carries one, the same on every delivery of the same order.</li>
 * </ul>
 *
 * <p>The consumer always uses manual acknowledgement. {@code basicQos(1)} keeps one message in flight, so the counters are easy
 * to read. Prefetch is the subject of episode 10.
 */
final class PaymentWorker {
    private PaymentWorker() { }

    /** Works until Ctrl+C, or until {@code limit} messages were handled ({@code limit <= 0}: no limit). */
    static void run(String name, AckOrder ackOrder, CrashPoint crash, boolean useKey, long chargeMillis, long limit)
            throws IOException, TimeoutException, InterruptedException {
        CardProvider provider = new CardProvider(Data.dir());
        PaymentStore store = new PaymentStore(Data.dir());
        CountDownLatch stopped = new CountDownLatch(1);
        AtomicLong handled = new AtomicLong();  // one message at a time (basicQos 1), so no two callbacks overlap
        try (Connection connection = Topology.connect(name);
             Channel channel = connection.createChannel()) {
            Topology.declareQueue(channel);
            // region readme:handle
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
            // endregion
            // region readme:consume
            channel.basicQos(1);
            boolean autoAck = false;  // manual acknowledgement: the worker decides when
            channel.basicConsume(Topology.QUEUE, autoAck, onMessage, consumerTag -> stopped.countDown());
            // endregion
            Log.info(name, "waiting for messages on '" + Topology.QUEUE + "', ack " + ackOrder.label() + " (Ctrl+C to stop)");
            stopped.await();
        }
    }

    // region readme:ack
    private static void acknowledge(Channel channel, long deliveryTag, String name, PaymentRequest payment) throws IOException {
        channel.basicAck(deliveryTag, false);
        Log.info(name, "acknowledged " + payment.eventId());
    }
    // endregion

    // region readme:halt
    /** What a killed process looks like to the broker: no ack, no channel.close(), no connection.close(). */
    private static void halt(String name, String where) {
        Log.info(name, "crashing " + where + ": the JVM halts now, with no clean shutdown");
        System.out.flush();
        Runtime.getRuntime().halt(1);
    }
    // endregion
}
