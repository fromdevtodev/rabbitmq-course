package com.fromdevtodev.rabbitmq.ordering;

/** Which version of the consumer's database logic runs. */
enum Mode {
    /** Apply every event as it arrives: the last one applied wins. */
    NAIVE,
    /** Apply an event only if its sequence number is the next one for this order. */
    CHECKED;

    static Mode parse(String text) {
        return switch (text.toLowerCase()) {
            case "naive" -> NAIVE;
            case "checked" -> CHECKED;
            default -> throw new IllegalArgumentException("unknown --mode '" + text + "' (use naive or checked)");
        };
    }

    String label() {
        return name().toLowerCase();
    }
}
