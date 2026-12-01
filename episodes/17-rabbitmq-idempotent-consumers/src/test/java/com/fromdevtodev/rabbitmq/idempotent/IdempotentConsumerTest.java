package com.fromdevtodev.rabbitmq.idempotent;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * No RabbitMQ needed. The tests that touch the database need the PostgreSQL of this folder ({@code ./run.sh up}); without it they are
 * skipped, not failed, so {@code ./run.sh test} always tells the truth about what it did run.
 */
class IdempotentConsumerTest {

    @BeforeEach
    void emptyTables() throws SQLException {
        if (Database.reachable()) {
            Database.recreate();
        }
    }

    @Test
    void theEventIdIsTheIdempotencyKeyAndSurvivesTheJsonRoundTrip() throws IOException {
        OrderEvent order = OrderEvent.of(1);
        assertEquals("evt_0001", order.eventId());
        assertEquals("ord_1041", order.orderId());
        assertEquals(OrderEvent.POINTS_PER_ORDER, order.points());
        assertEquals(order, EventJson.fromBytes(EventJson.toBytes(order)));
    }

    @Test
    void modesAndCrashPointsAreParsedFromTheirNames() {
        assertEquals(Mode.MARKER_FIRST, Mode.parse("marker-first"));
        assertEquals(Crash.AFTER_COMMIT, Crash.parse("after-commit"));
        assertThrows(IllegalArgumentException.class, () -> Mode.parse("exactly-once"));
    }

    // region readme:test
    @Test
    void theNaiveConsumerAwardsThePointsOnEveryDelivery() throws SQLException {
        Assumptions.assumeTrue(Database.reachable(), "needs PostgreSQL: ./run.sh up");
        OrderEvent order = OrderEvent.of(1);
        try (Connection db = Database.open()) {
            Awards.apply(db, Mode.NAIVE, order, () -> { });
            Awards.apply(db, Mode.NAIVE, order, () -> { });        // the same event, delivered twice
        }
        assertEquals(2 * OrderEvent.POINTS_PER_ORDER, Database.points(OrderEvent.CUSTOMER));
    }

    @Test
    void theAtomicConsumerAwardsThePointsOnceWhateverTheNumberOfDeliveries() throws SQLException {
        Assumptions.assumeTrue(Database.reachable(), "needs PostgreSQL: ./run.sh up");
        OrderEvent order = OrderEvent.of(1);
        try (Connection db = Database.open()) {
            assertEquals(Awards.Outcome.AWARDED, Awards.apply(db, Mode.ATOMIC, order, () -> { }));
            assertEquals(Awards.Outcome.DUPLICATE, Awards.apply(db, Mode.ATOMIC, order, () -> { }));
            assertEquals(Awards.Outcome.DUPLICATE, Awards.apply(db, Mode.ATOMIC, order, () -> { }));
        }
        assertEquals(OrderEvent.POINTS_PER_ORDER, Database.points(OrderEvent.CUSTOMER));
        assertEquals(1, Database.inboxRows());
    }

    @Test
    void aMarkerCommittedBeforeThePointsLosesThePointsWhenTheWorkerDiesBetweenThem() throws SQLException {
        Assumptions.assumeTrue(Database.reachable(), "needs PostgreSQL: ./run.sh up");
        OrderEvent order = OrderEvent.of(1);
        try (Connection db = Database.open()) {
            assertThrows(IllegalStateException.class, () -> Awards.apply(db, Mode.MARKER_FIRST, order, () -> {
                throw new IllegalStateException("the worker dies here");
            }));
        }
        try (Connection db = Database.open()) {
            // the redelivery finds the marker, concludes that the work was done, and skips it
            assertEquals(Awards.Outcome.DUPLICATE, Awards.apply(db, Mode.MARKER_FIRST, order, () -> { }));
        }
        assertEquals(1, Database.inboxRows());
        assertEquals(0, Database.points(OrderEvent.CUSTOMER));
    }

    @Test
    void aFailureInsideTheAtomicTransactionLeavesNoMarkerBehind() throws SQLException {
        Assumptions.assumeTrue(Database.reachable(), "needs PostgreSQL: ./run.sh up");
        OrderEvent broken = new OrderEvent("evt_0009", "ord_1049", null, 50);   // a customer id of null cannot be stored
        try (Connection db = Database.open()) {
            assertThrows(SQLException.class, () -> Awards.apply(db, Mode.ATOMIC, broken, () -> { }));
        }
        assertEquals(0, Database.inboxRows());                                    // the marker was rolled back with the failed change
    }
    // endregion
}
