package com.fromdevtodev.rabbitmq.retries;

/**
 * The retry policy written as plain code, with no broker in it, so that it can be read and tested on its own. The worker calls it;
 * the broker never does.
 *
 * <p>A policy answers three questions: how many attempts a message gets, which failures are retried at all, and what happens when
 * the answer is "no more": the message is parked. (The fourth part, who is told, is {@link ParkingWatcher}.)
 */
final class Rules {
    private Rules() { }

    /** What went wrong while handling one message. */
    enum Failure {
        NONE("no failure", false),
        INVALID_ORDER("the order has no email address", true),            // permanent: no attempt will ever send it
        PROVIDER_DOWN("the mail provider answered 503", false);            // transient: it may pass

        private final String reason;
        private final boolean permanent;

        Failure(String reason, boolean permanent) {
            this.reason = reason;
            this.permanent = permanent;
        }

        String reason() {
            return reason;
        }

        boolean permanent() {
            return permanent;
        }
    }

    /** What the worker does with the delivery: acknowledge it, send it to the retry queue, or park it. */
    enum Outcome { ACK, RETRY, PARK }

    /**
     * The retry policy. {@code maxAttempts} counts deliveries, the first one included (0 means no limit: the anti-pattern of the
     * first demo). {@code retryInvalid} says whether a permanent failure is retried too (true is the naive "retry everything").
     */
    record Policy(int maxAttempts, boolean retryInvalid) {
        boolean unbounded() {
            return maxAttempts <= 0;
        }

        boolean exhausted(int attempt) {
            return !unbounded() && attempt >= maxAttempts;
        }
    }

    // region readme:decide
    /** One answer per failure and attempt. {@code attempt} is 1 for the first delivery. */
    static Outcome decide(Failure failure, int attempt, Policy policy) {
        if (failure == Failure.NONE) {
            return Outcome.ACK;                                       // the work is done: acknowledge
        }
        if (failure.permanent() && !policy.retryInvalid()) {
            return Outcome.PARK;                                      // trying again changes nothing: park it now
        }
        return policy.exhausted(attempt)
                ? Outcome.PARK                                        // the limit is reached: park it
                : Outcome.RETRY;                                      // another attempt, after the retry delay
    }
    // endregion

    /** Why a message was parked, in words a person can read in the parking queue. */
    static String parkedBecause(Failure failure, int attempt, Policy policy) {
        return failure.permanent() && !policy.retryInvalid()
                ? "not retried: " + failure.reason()
                : "retries exhausted at attempt " + attempt + " of " + policy.maxAttempts() + ": " + failure.reason();
    }
}
