package com.fromdevtodev.rabbitmq.ackgap;

import java.util.Locale;

/**
 * The message used in every demo: an order was placed and its card must be charged. The sequence number is baked into the
 * event ID ({@code evt_0001}, ...) so it is easy to follow one message across publisher, worker and queue.
 *
 * <p>The event ID identifies the <em>message</em> and the order ID identifies the <em>business operation</em>. The broker's
 * delivery number identifies neither: it only names one delivery on one channel.
 */
public record PaymentRequest(String eventId, String orderId, long amountCents, String type) {
    public static final String TYPE = "payment.requested";
    /** The same amount in every demo: 49.90 EUR. */
    public static final long AMOUNT_CENTS = 4_990;

    /** Message number {@code sequence} (1, 2, 3, ...); the order is {@code ord_1001} for message 1, and so on. */
    public static PaymentRequest of(long sequence) {
        return new PaymentRequest(
                String.format(Locale.ROOT, "evt_%04d", sequence),
                String.format(Locale.ROOT, "ord_%d", 1000 + sequence),
                AMOUNT_CENTS,
                TYPE);
    }

    /** "49.90 EUR", the way the logs and the ledger show it. */
    public String amountText() {
        return Money.text(amountCents);
    }
}
