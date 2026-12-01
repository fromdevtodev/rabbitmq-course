package com.fromdevtodev.rabbitmq.idempotent;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import java.io.IOException;
import java.sql.SQLException;
import java.util.concurrent.TimeoutException;

/** Declares the starting point of every experiment: the exchange, the queue and the binding, and the two tables, both empty. */
final class Setup {
    private Setup() { }

    static void run() throws IOException, TimeoutException, SQLException {
        try (Connection connection = Topology.connect("setup");
             Channel channel = connection.createChannel()) {
            Topology.declare(channel);
            Log.info("setup", "queue '" + Topology.QUEUE + "' (classic) bound to '" + Topology.EXCHANGE + "' with key " + Topology.ROUTING_KEY);
        }
        Database.recreate();
        Log.info("setup", "tables loyalty_balance and inbox created, both empty");
    }
}
