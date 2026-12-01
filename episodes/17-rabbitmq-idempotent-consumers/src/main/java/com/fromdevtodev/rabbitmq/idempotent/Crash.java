package com.fromdevtodev.rabbitmq.idempotent;

/**
 * Where the demo worker dies. The crash is produced by halting the JVM: no acknowledgement, no {@code channel.close()}, no shutdown
 * hooks, exactly what a killed process leaves behind. The hook is part of the demo, not of the pattern, and the log says so.
 */
enum Crash {
    /** The worker never crashes. */
    NONE,
    /** After the inbox row is committed and before the points are added (only meaningful in marker-first mode). */
    AFTER_MARKER,
    /** After the database commit and before the ack: the ack gap. */
    AFTER_COMMIT;

    static Crash parse(String text) {
        return switch (text.toLowerCase().replace('_', '-')) {
            case "none" -> NONE;
            case "after-marker" -> AFTER_MARKER;
            case "after-commit" -> AFTER_COMMIT;
            default -> throw new IllegalArgumentException("unknown --crash '" + text + "' (use none, after-marker or after-commit)");
        };
    }

    /** Kills the JVM on the spot. Never returns. */
    static void halt(String who, String where) {
        Log.info(who, "demo crash: " + where + " (the JVM halts now)");
        System.out.flush();
        Runtime.getRuntime().halt(137);
    }
}
