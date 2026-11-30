package com.fromdevtodev.rabbitmq.ackgap;

import java.util.Locale;

/**
 * Where the demo worker dies. The crash is produced by halting the JVM: no acknowledgement, no {@code channel.close()}, no
 * {@code connection.close()}, which is what a killed process looks like to the broker.
 */
enum CrashPoint {
    /** The worker never crashes. */
    NONE,
    /** The card was charged and the result saved, and the acknowledgement was not sent yet: the ack gap. */
    AFTER_SAVE,
    /** The acknowledgement was just sent and nothing was done yet (only meaningful with {@code --ack before-work}). */
    AFTER_ACK;

    static CrashPoint parse(String text) {
        return switch (text.toLowerCase(Locale.ROOT)) {
            case "none" -> NONE;
            case "after-save" -> AFTER_SAVE;
            case "after-ack" -> AFTER_ACK;
            default -> throw new IllegalArgumentException("unknown --crash '" + text + "' (use none, after-save or after-ack)");
        };
    }
}
