package com.fromdevtodev.rabbitmq.ordering;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * No RabbitMQ needed. The tests that touch the database need the PostgreSQL of this folder ({@code ./run.sh up}); without it they are
 * skipped, not failed, so {@code ./run.sh test} always tells the truth about what it did run.
 */
class OrderingTest {

    @BeforeEach
    void freshTable() throws SQLException {
        if (Database.reachable()) {
            Database.recreate();
        }
    }

    @Test
    void theSequenceNumberIsPerOrderAndSurvivesTheJsonRoundTrip() throws IOException {
        OrderEvent paid = OrderEvent.of(1);
        OrderEvent cancelled = OrderEvent.of(2);
        assertEquals("paid", paid.type());
        assertEquals("cancelled", cancelled.type());
        assertEquals(OrderEvent.ORDER, cancelled.orderId());
        assertEquals(2, cancelled.seq());
        assertEquals(cancelled, EventJson.fromBytes(EventJson.toBytes(cancelled)));
    }

    @Test
    void modesAreParsedFromTheirNames() {
        assertEquals(Mode.CHECKED, Mode.parse("checked"));
        assertThrows(IllegalArgumentException.class, () -> Mode.parse("ordered"));
    }

    @Test
    void theAttemptCountComesFromTheXDeathHeaderOfTheWorkQueueOnly() {
        assertEquals(0, XDeath.failures(null, Topology.QUEUE));
        assertEquals(0, XDeath.failures(Map.of(), Topology.QUEUE));
        Map<String, Object> headers = Map.of("x-death", List.of(
                Map.of("queue", Topology.QUEUE, "reason", "rejected", "count", 2L),
                Map.of("queue", Topology.RETRY_QUEUE, "reason", "expired", "count", 2L)));
        assertEquals(2, XDeath.failures(headers, Topology.QUEUE));
    }

    // region readme:test
    @Test
    void theNaiveConsumerLetsTheLastEventToArriveWin() throws SQLException {
        Assumptions.assumeTrue(Database.reachable(), "needs PostgreSQL: ./run.sh up");
        try (Connection db = Database.open()) {
            Orders.apply(db, Mode.NAIVE, OrderEvent.of(2));          // cancelled arrives first ...
            Orders.apply(db, Mode.NAIVE, OrderEvent.of(1));          // ... and paid arrives late
        }
        assertEquals("paid", Database.status(OrderEvent.ORDER));      // the order was cancelled, and it says paid
    }

    @Test
    void theCheckedConsumerAppliesEventsInSequenceWhateverTheArrivalOrder() throws SQLException {
        Assumptions.assumeTrue(Database.reachable(), "needs PostgreSQL: ./run.sh up");
        try (Connection db = Database.open()) {
            assertEquals(Orders.Outcome.GAP, Orders.apply(db, Mode.CHECKED, OrderEvent.of(2)));      // too soon: paid is missing
            assertEquals(Orders.Outcome.APPLIED, Orders.apply(db, Mode.CHECKED, OrderEvent.of(1)));
            assertEquals(Orders.Outcome.APPLIED, Orders.apply(db, Mode.CHECKED, OrderEvent.of(2)));  // the retry of cancelled
            assertEquals(Orders.Outcome.STALE, Orders.apply(db, Mode.CHECKED, OrderEvent.of(1)));    // a late copy of paid
        }
        assertEquals("cancelled", Database.status(OrderEvent.ORDER));
        assertEquals(2, Database.lastSeq(OrderEvent.ORDER));
    }
    // endregion
}
