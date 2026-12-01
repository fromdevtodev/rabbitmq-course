package com.fromdevtodev.rabbitmq.idempotent;

import java.util.Locale;

/**
 * The message used in every demo: an order that is worth loyalty points. The sequence number is baked into the IDs
 * ({@code evt_0001} / {@code ord_1041}, ...) so it is easy to follow one message through the log.
 *
 * <p>The {@code eventId} is the <b>idempotency key</b> of this episode: it is created once, by the producer, when the order is placed,
 * and it travels inside every copy of the message. A delivery tag is never a key: it belongs to one channel and changes with every
 * delivery.
 */
public record OrderEvent(String eventId, String orderId, String customerId, int points) {

    /** The customer who earns the points in every demo. */
    public static final String CUSTOMER = "cus_77";
    /** What one order is worth. */
    public static final int POINTS_PER_ORDER = 50;

    /** Event number {@code sequence} (1, 2, 3, ...): order {@code 1040 + sequence}, worth {@link #POINTS_PER_ORDER} points. */
    public static OrderEvent of(long sequence) {
        return new OrderEvent(
                String.format(Locale.ROOT, "evt_%04d", sequence),
                "ord_" + (1040 + sequence),
                CUSTOMER,
                POINTS_PER_ORDER);
    }
}
