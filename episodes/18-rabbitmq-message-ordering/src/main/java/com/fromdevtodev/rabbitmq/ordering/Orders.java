package com.fromdevtodev.rabbitmq.ordering;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * What a consumer does with one event of an order: write its status. {@link Mode#NAIVE} writes whatever arrives; {@link Mode#CHECKED}
 * is the sequence number check: it writes an event only if it is the next one for that order.
 */
final class Orders {
    private Orders() { }

    enum Outcome {
        /** The event was written. */
        APPLIED,
        /** An event with this sequence number, or a later one, was already applied: this one is old news. */
        STALE,
        /** An earlier event of this order has not been applied yet: this one came too soon. */
        GAP
    }

    // region readme:check
    static Outcome apply(Connection db, Mode mode, OrderEvent event) throws SQLException {
        if (mode == Mode.NAIVE) {
            write(db, "UPDATE orders SET status = ?, last_seq = ? WHERE order_id = ?", event, -1);
            return Outcome.APPLIED;                                      // the last event to arrive wins
        }
        // One statement, so there is no gap between the check and the write: it matches only if this is the next event of the order.
        int rows = write(db, "UPDATE orders SET status = ?, last_seq = ? WHERE order_id = ? AND last_seq = ?", event, event.seq() - 1);
        if (rows == 1) {
            return Outcome.APPLIED;
        }
        return Database.lastSeq(db, event.orderId()) >= event.seq() ? Outcome.STALE : Outcome.GAP;
    }
    // endregion

    /** Runs the statement with the event's status, sequence number and order; {@code expectedLast >= 0} is the fourth parameter. */
    private static int write(Connection db, String sql, OrderEvent event, int expectedLast) throws SQLException {
        try (PreparedStatement statement = db.prepareStatement(sql)) {
            statement.setString(1, event.type());
            statement.setInt(2, event.seq());
            statement.setString(3, event.orderId());
            if (expectedLast >= 0) {
                statement.setInt(4, expectedLast);
            }
            return statement.executeUpdate();
        }
    }
}
