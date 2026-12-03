package com.fromdevtodev.rabbitmq.ordering;

import java.util.Locale;

/**
 * The message used in every demo: one event in the life of one order. Two events are enough to show everything this episode is about:
 * the order is paid (sequence 1) and then cancelled (sequence 2). Whatever happens in between, the correct final status is
 * {@code cancelled}.
 *
 * <p>The {@code seq} is a <b>per-order sequence number</b>: the producer (the service that owns the order) numbers the events of one
 * order 1, 2, 3, ... when it creates them. It is not the delivery tag and not the message ID: it says which event of THIS order comes
 * next, and it is the only thing a consumer can check the order against.
 */
public record OrderEvent(String eventId, String orderId, String type, int seq) {

    /** The order of every demo. */
    public static final String ORDER = "ord_1041";

    /** Event number {@code seq}: 1 is {@code paid}, 2 is {@code cancelled}, 3 and later are {@code shipped}. */
    public static OrderEvent of(int seq) {
        String type = switch (seq) {
            case 1 -> "paid";
            case 2 -> "cancelled";
            default -> "shipped";
        };
        return new OrderEvent(String.format(Locale.ROOT, "evt_%04d", seq), ORDER, type, seq);
    }
}
