package com.fromdevtodev.rabbitmq.ordering;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * The PostgreSQL side of the episode: one table, {@code orders}, with the status of each order and the sequence number of the last
 * event applied to it. Plain JDBC, so every statement is visible on screen.
 */
final class Database {
    private Database() { }

    // region readme:schema
    private static final String ORDERS_TABLE = """
            CREATE TABLE IF NOT EXISTS orders (
                order_id text PRIMARY KEY,
                status   text NOT NULL,
                last_seq integer NOT NULL)""";
    // endregion

    static Connection open() throws SQLException {
        return DriverManager.getConnection(
                setting("DB_URL", "jdbc:postgresql://localhost:5432/shop"),
                setting("DB_USER", "shop"),
                setting("DB_PASSWORD", "shop"));
    }

    /** True when the database answers: the tests that need it skip themselves otherwise. */
    static boolean reachable() {
        try {
            open().close();
            return true;
        } catch (SQLException unreachable) {
            return false;
        }
    }

    /** Drops the table and creates it again with one new order at sequence 0: every experiment starts from nothing. */
    static void recreate() throws SQLException {
        drop();
        try (Connection db = open(); Statement statement = db.createStatement()) {
            statement.execute(ORDERS_TABLE);
            statement.execute("INSERT INTO orders (order_id, status, last_seq) VALUES ('" + OrderEvent.ORDER + "', 'new', 0)");
        }
    }

    static void drop() throws SQLException {
        try (Connection db = open(); Statement statement = db.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS orders");
        }
    }

    /** The status of an order ({@code new}, {@code paid}, {@code cancelled}), or {@code -} when there is no row. */
    static String status(String orderId) throws SQLException {
        try (Connection db = open();
             PreparedStatement statement = db.prepareStatement("SELECT status FROM orders WHERE order_id = ?")) {
            statement.setString(1, orderId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getString(1) : "-";
            }
        }
    }

    /** The sequence number of the last event applied to the order (0 when none). */
    static int lastSeq(Connection db, String orderId) throws SQLException {
        try (PreparedStatement statement = db.prepareStatement("SELECT last_seq FROM orders WHERE order_id = ?")) {
            statement.setString(1, orderId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getInt(1) : 0;
            }
        }
    }

    static int lastSeq(String orderId) throws SQLException {
        try (Connection db = open()) {
            return lastSeq(db, orderId);
        }
    }

    private static String setting(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }
}
