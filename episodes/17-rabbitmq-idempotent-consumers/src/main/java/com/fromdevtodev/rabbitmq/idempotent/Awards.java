package com.fromdevtodev.rabbitmq.idempotent;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * The business logic of the points worker: what happens in the database when an order event arrives. Three versions, the three steps
 * of the episode. Only the last one makes a repeated delivery harmless.
 */
final class Awards {
    private Awards() { }

    /** What the database did with one delivery. */
    enum Outcome { AWARDED, DUPLICATE }

    /**
     * Handles one delivery. {@code afterMarker} runs in marker-first mode between the two transactions; it is the demo's crash point
     * (and a test's), and does nothing in the other modes.
     */
    static Outcome apply(Connection db, Mode mode, OrderEvent order, Runnable afterMarker) throws SQLException {
        return switch (mode) {
            case NAIVE -> naive(db, order);
            case MARKER_FIRST -> markerFirst(db, order, afterMarker);
            case ATOMIC -> atomic(db, order);
        };
    }

    // region readme:naive
    private static Outcome naive(Connection db, OrderEvent order) throws SQLException {
        db.setAutoCommit(true);
        addPoints(db, order.customerId(), order.points());      // every delivery adds the points again
        return Outcome.AWARDED;
    }
    // endregion

    // region readme:marker-first
    private static Outcome markerFirst(Connection db, OrderEvent order, Runnable afterMarker) throws SQLException {
        db.setAutoCommit(true);
        boolean first = insertMarker(db, order.eventId());       // committed on its own
        afterMarker.run();                                       // a crash here leaves the marker and no points
        if (!first) {
            return Outcome.DUPLICATE;
        }
        addPoints(db, order.customerId(), order.points());       // a second, separate transaction
        return Outcome.AWARDED;
    }
    // endregion

    // region readme:atomic
    private static Outcome atomic(Connection db, OrderEvent order) throws SQLException {
        db.setAutoCommit(false);
        try {
            boolean first = insertMarker(db, order.eventId());   // 1 row inserted, or 0 if the event is already there
            if (first) {
                addPoints(db, order.customerId(), order.points());
            }
            db.commit();                                         // marker and points commit together, or not at all
            return first ? Outcome.AWARDED : Outcome.DUPLICATE;
        } catch (SQLException | RuntimeException failure) {
            db.rollback();
            throw failure;
        }
    }
    // endregion

    // region readme:inbox-insert
    /** True when this event was not in the inbox yet. The primary key does the checking, so there is no read-then-write race. */
    private static boolean insertMarker(Connection db, String eventId) throws SQLException {
        try (PreparedStatement statement = db.prepareStatement(
                "INSERT INTO inbox (event_id) VALUES (?) ON CONFLICT (event_id) DO NOTHING")) {
            statement.setString(1, eventId);
            return statement.executeUpdate() == 1;
        }
    }
    // endregion

    private static void addPoints(Connection db, String customerId, int points) throws SQLException {
        try (PreparedStatement statement = db.prepareStatement(
                "INSERT INTO loyalty_balance (customer_id, points) VALUES (?, ?) "
                        + "ON CONFLICT (customer_id) DO UPDATE SET points = loyalty_balance.points + EXCLUDED.points")) {
            statement.setString(1, customerId);
            statement.setInt(2, points);
            statement.executeUpdate();
        }
    }
}
