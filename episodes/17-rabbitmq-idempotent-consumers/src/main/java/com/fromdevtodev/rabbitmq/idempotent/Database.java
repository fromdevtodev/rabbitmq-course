package com.fromdevtodev.rabbitmq.idempotent;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * The PostgreSQL side of the episode: the business table {@code loyalty_balance} (the points of each customer) and the
 * {@code inbox} table (one row per event this service has already handled). Plain JDBC, so every statement is visible on screen.
 *
 * <p>Both tables live in <b>one database</b>. That is what makes an atomic commit of the marker and the business change possible:
 * a transaction cannot span two systems.
 */
final class Database {
    private Database() { }

    // region readme:schema
    private static final String BALANCE_TABLE = """
            CREATE TABLE IF NOT EXISTS loyalty_balance (
                customer_id text PRIMARY KEY,
                points      integer NOT NULL)""";

    private static final String INBOX_TABLE = """
            CREATE TABLE IF NOT EXISTS inbox (
                event_id    text PRIMARY KEY,
                received_at timestamptz NOT NULL DEFAULT now())""";
    // endregion

    static Connection open() throws SQLException {
        return DriverManager.getConnection(
                setting("DB_URL", "jdbc:postgresql://localhost:5432/loyalty"),
                setting("DB_USER", "loyalty"),
                setting("DB_PASSWORD", "loyalty"));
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

    /** Drops both tables and creates them again, empty: every experiment starts from nothing. */
    static void recreate() throws SQLException {
        drop();
        try (Connection db = open(); Statement statement = db.createStatement()) {
            statement.execute(BALANCE_TABLE);
            statement.execute(INBOX_TABLE);
        }
    }

    static void drop() throws SQLException {
        try (Connection db = open(); Statement statement = db.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS inbox");
            statement.execute("DROP TABLE IF EXISTS loyalty_balance");
        }
    }

    /** The points of a customer (0 when the customer has no row yet). */
    static int points(String customerId) throws SQLException {
        try (Connection db = open();
             PreparedStatement statement = db.prepareStatement("SELECT points FROM loyalty_balance WHERE customer_id = ?")) {
            statement.setString(1, customerId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getInt(1) : 0;
            }
        }
    }

    /** How many events the inbox holds. */
    static int inboxRows() throws SQLException {
        try (Connection db = open(); Statement statement = db.createStatement();
             ResultSet result = statement.executeQuery("SELECT count(*) FROM inbox")) {
            result.next();
            return result.getInt(1);
        }
    }

    private static String setting(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }
}
