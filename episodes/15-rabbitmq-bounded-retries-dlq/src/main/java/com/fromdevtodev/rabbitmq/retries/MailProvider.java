package com.fromdevtodev.rabbitmq.retries;

import java.util.HashMap;
import java.util.Map;

/**
 * The fake mail provider. It never sends anything. It answers "503" to the first {@code N} attempts of the events it was told to
 * fail ({@code --provider-fails evt_0004=2}), and it cannot send an order that has no email address. Because the answer depends on
 * the attempt count that comes from the message, it is the same whichever worker handles the message.
 */
final class MailProvider {
    private final Map<String, Integer> failFirst;

    MailProvider(Map<String, Integer> failFirst) {
        this.failFirst = Map.copyOf(failFirst);
    }

    /** {@code "evt_0004=2,evt_0005=1"} (empty text: no failures). */
    static MailProvider parse(String text) {
        Map<String, Integer> failFirst = new HashMap<>();
        for (String part : text.split(",")) {
            if (part.isBlank()) {
                continue;
            }
            String[] pair = part.trim().split("=");
            if (pair.length != 2) {
                throw new IllegalArgumentException("expected evt_0004=2, got: " + part);
            }
            failFirst.put(pair[0].trim(), Integer.parseInt(pair[1].trim()));
        }
        return new MailProvider(failFirst);
    }

    /** What happens when the worker asks the provider to send the email of {@code order} on its {@code attempt}-th delivery. */
    Rules.Failure send(OrderEvent order, int attempt) {
        if (!order.hasEmailAddress()) {
            return Rules.Failure.INVALID_ORDER;
        }
        return attempt <= failFirst.getOrDefault(order.eventId(), 0) ? Rules.Failure.PROVIDER_DOWN : Rules.Failure.NONE;
    }
}
