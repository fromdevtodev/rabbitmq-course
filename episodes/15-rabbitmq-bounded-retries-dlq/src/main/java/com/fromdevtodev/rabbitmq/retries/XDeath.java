package com.fromdevtodev.rabbitmq.retries;

import java.util.List;
import java.util.Map;

/**
 * Reads the attempt count from the message itself. Every time RabbitMQ dead-letters a message it records the death in the
 * {@code x-death} header: one entry per (queue, reason), with a {@code count}. The work queue's rejections are the entry whose
 * queue is {@code notifications.email} and whose reason is {@code rejected}: its count is how many times a worker gave up on this
 * message, whichever worker it was and however often the worker restarted.
 *
 * <p>JDK only: the headers arrive from the Java client as plain maps and lists (strings as {@code LongString}, which is why the
 * comparison goes through {@code toString()}).
 */
final class XDeath {
    private XDeath() { }

    // region readme:xdeath
    /** How many times a consumer rejected this message in {@code queue}; 0 for a message that was never dead-lettered. */
    static int failures(Map<String, Object> headers, String queue) {
        if (headers == null || !(headers.get("x-death") instanceof List<?> deaths)) {
            return 0;
        }
        long total = 0;
        for (Object entry : deaths) {
            if (entry instanceof Map<?, ?> death
                    && queue.equals(String.valueOf(death.get("queue")))
                    && "rejected".equals(String.valueOf(death.get("reason")))
                    && death.get("count") instanceof Number count) {
                total += count.longValue();
            }
        }
        return (int) total;
    }
    // endregion
}
