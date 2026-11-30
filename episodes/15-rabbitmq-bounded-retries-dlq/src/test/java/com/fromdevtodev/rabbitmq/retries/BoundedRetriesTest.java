package com.fromdevtodev.rabbitmq.retries;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** No broker needed: these cover the retry policy and the small pieces of the project that do not talk to RabbitMQ. */
class BoundedRetriesTest {
    private static final Rules.Policy THREE = new Rules.Policy(3, true);
    private static final Rules.Policy THREE_NO_INVALID_RETRY = new Rules.Policy(3, false);
    private static final Rules.Policy NO_LIMIT = new Rules.Policy(0, true);

    // region readme:test
    @Test
    void aFailureIsRetriedUntilTheLimitAndThenParked() {
        assertEquals(Rules.Outcome.RETRY, Rules.decide(Rules.Failure.INVALID_ORDER, 1, THREE));
        assertEquals(Rules.Outcome.RETRY, Rules.decide(Rules.Failure.INVALID_ORDER, 2, THREE));
        assertEquals(Rules.Outcome.PARK, Rules.decide(Rules.Failure.INVALID_ORDER, 3, THREE));
    }

    @Test
    void withoutALimitTheMessageIsNeverParked() {
        for (int attempt = 1; attempt <= 1_000; attempt++) {
            assertEquals(Rules.Outcome.RETRY, Rules.decide(Rules.Failure.INVALID_ORDER, attempt, NO_LIMIT));
        }
    }

    @Test
    void aPermanentFailureIsParkedAtOnceWhenInvalidOrdersAreNotRetried() {
        assertEquals(Rules.Outcome.PARK, Rules.decide(Rules.Failure.INVALID_ORDER, 1, THREE_NO_INVALID_RETRY));
        assertEquals(Rules.Outcome.RETRY, Rules.decide(Rules.Failure.PROVIDER_DOWN, 1, THREE_NO_INVALID_RETRY));
        assertEquals(Rules.Outcome.RETRY, Rules.decide(Rules.Failure.PROVIDER_DOWN, 2, THREE_NO_INVALID_RETRY));
    }

    @Test
    void aSuccessIsAcknowledgedWhateverTheAttempt() {
        assertEquals(Rules.Outcome.ACK, Rules.decide(Rules.Failure.NONE, 1, THREE));
        assertEquals(Rules.Outcome.ACK, Rules.decide(Rules.Failure.NONE, 3, THREE));   // a failure that passed on the last attempt
    }
    // endregion

    @Test
    void theParkingReasonSaysWhyInWords() {
        assertEquals("not retried: the order has no email address",
                Rules.parkedBecause(Rules.Failure.INVALID_ORDER, 1, THREE_NO_INVALID_RETRY));
        assertEquals("retries exhausted at attempt 3 of 3: the mail provider answered 503",
                Rules.parkedBecause(Rules.Failure.PROVIDER_DOWN, 3, THREE));
    }

    // region readme:xdeath-test
    @Test
    void theAttemptCountComesFromTheXDeathHeaderOfTheMessage() {
        Map<String, Object> afterTwoRejections = Map.of("x-death", List.of(
                Map.of("queue", "notifications.email.retry", "reason", "expired", "count", 2L),
                Map.of("queue", "notifications.email", "reason", "rejected", "count", 2L)));
        assertEquals(2, XDeath.failures(afterTwoRejections, "notifications.email"));
        assertEquals(0, XDeath.failures(null, "notifications.email"));                  // a first delivery has no x-death
        assertEquals(0, XDeath.failures(Map.of(), "notifications.email"));
    }
    // endregion

    @Test
    void onlyRejectionsInTheWorkQueueAreCounted() {
        Map<String, Object> headers = Map.of("x-death", List.of(
                Map.of("queue", "notifications.email.retry", "reason", "expired", "count", 7L),
                Map.of("queue", "other.queue", "reason", "rejected", "count", 5L)));
        assertEquals(0, XDeath.failures(headers, "notifications.email"));
    }

    @Test
    void theProviderFailsTheFirstAttemptsOfTheEventsItWasToldTo() {
        MailProvider provider = MailProvider.parse("evt_0004=2");
        OrderEvent four = OrderEvent.of(4, false);
        assertEquals(Rules.Failure.PROVIDER_DOWN, provider.send(four, 1));
        assertEquals(Rules.Failure.PROVIDER_DOWN, provider.send(four, 2));
        assertEquals(Rules.Failure.NONE, provider.send(four, 3));
        assertEquals(Rules.Failure.NONE, provider.send(OrderEvent.of(1, false), 1));
        assertEquals(Rules.Failure.INVALID_ORDER, provider.send(OrderEvent.of(2, true), 1));
        assertEquals(Rules.Failure.NONE, MailProvider.parse("").send(four, 1));
    }

    @Test
    void theWatcherAlertsOnlyWhenThereIsSomethingNewToRead() {
        assertFalse(ParkingWatcher.shouldAlert(0, 0));
        assertTrue(ParkingWatcher.shouldAlert(1, 0));
        assertFalse(ParkingWatcher.shouldAlert(1, 1));    // the same parked message does not alert again
        assertTrue(ParkingWatcher.shouldAlert(2, 1));
        assertFalse(ParkingWatcher.shouldAlert(0, 2));    // somebody emptied the queue
    }

    @Test
    void theRunningExampleUsesTheSheetsIds() {
        assertEquals("evt_0001", OrderEvent.of(1, false).eventId());
        assertEquals("ord_1041", OrderEvent.of(1, false).orderId());
        assertEquals("evt_0002", OrderEvent.of(2, true).eventId());
        assertEquals("ord_1042", OrderEvent.of(2, true).orderId());
        assertEquals("ord_1044", OrderEvent.of(4, false).orderId());
        assertNull(OrderEvent.of(2, true).customerEmail());
    }

    @Test
    void theEventSurvivesTheTripThroughBytes() throws IOException {
        OrderEvent order = OrderEvent.of(2, true);
        assertEquals(order, EventJson.fromBytes(EventJson.toBytes(order)));
    }

    @Test
    void namesMatchTheEpisode() {
        assertEquals("orders", Topology.EXCHANGE);
        assertEquals("orders.retry", Topology.RETRY_EXCHANGE);
        assertEquals("notifications.email", Topology.QUEUE);
        assertEquals("notifications.email.retry", Topology.RETRY_QUEUE);
        assertEquals("notifications.email.parking", Topology.PARKING_QUEUE);
        assertEquals(2_000, Topology.RETRY_DELAY_MS);
    }

    @Test
    void optionsAreParsedAndDefaulted() {
        Args args = new Args(new String[] {"work", "--max-attempts", "3", "--work-ms", "250"}, 1);
        assertEquals(3, args.number("max-attempts", 0));
        assertEquals(250, args.number("work-ms", 700));
        assertEquals("false", args.text("retry-invalid", "false"));
    }

    @Test
    void anOptionWithoutAValueIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> new Args(new String[] {"work", "--max-attempts"}, 1));
    }
}
