package com.fromdevtodev.rabbitmq.ackgap;

import java.util.Locale;

/**
 * Where the acknowledgement goes in the worker's job. In both orders the consumer uses manual acknowledgement; only the
 * moment of the {@code basicAck} changes.
 */
enum AckOrder {
    /** Charge the card, save the result, then acknowledge. The safe place, and the one with the gap. */
    AFTER_WORK("after-work"),
    /** Acknowledge first, then charge and save. It looks like it closes the gap. */
    BEFORE_WORK("before-work");

    private final String label;

    AckOrder(String label) {
        this.label = label;
    }

    String label() {
        return label;
    }

    static AckOrder parse(String text) {
        return switch (text.toLowerCase(Locale.ROOT)) {
            case "after-work" -> AFTER_WORK;
            case "before-work" -> BEFORE_WORK;
            default -> throw new IllegalArgumentException("unknown --ack '" + text + "' (use after-work or before-work)");
        };
    }
}
