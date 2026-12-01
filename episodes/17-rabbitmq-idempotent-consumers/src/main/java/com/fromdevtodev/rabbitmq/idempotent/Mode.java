package com.fromdevtodev.rabbitmq.idempotent;

/** The three versions of the consumer that the episode builds, in the order it builds them. */
enum Mode {
    /** The work, then the ack. No protection against a second delivery. */
    NAIVE,
    /** An inbox row, committed on its own, and then the business change in a second transaction. The marker can survive a crash alone. */
    MARKER_FIRST,
    /** The inbox row and the business change in one transaction: both commit, or neither does. */
    ATOMIC;

    static Mode parse(String text) {
        return switch (text.toLowerCase().replace('_', '-')) {
            case "naive" -> NAIVE;
            case "marker-first" -> MARKER_FIRST;
            case "atomic" -> ATOMIC;
            default -> throw new IllegalArgumentException("unknown --mode '" + text + "' (use naive, marker-first or atomic)");
        };
    }
}
