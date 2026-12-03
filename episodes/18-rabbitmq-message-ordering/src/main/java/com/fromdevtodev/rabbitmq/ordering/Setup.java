package com.fromdevtodev.rabbitmq.ordering;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import java.io.IOException;
import java.sql.SQLException;
import java.util.concurrent.TimeoutException;

/** Declares the starting point of every experiment: the exchanges and queues, and the {@code orders} table with one new order. */
final class Setup {
    private Setup() { }

    static void run(boolean singleActiveConsumer) throws IOException, TimeoutException, SQLException {
        try (Connection connection = Topology.connect("setup");
             Channel channel = connection.createChannel()) {
            Topology.declare(channel, singleActiveConsumer);
            Log.info("setup", "queue '" + Topology.QUEUE + "' bound to '" + Topology.EXCHANGE + "' with key " + Topology.ROUTING_KEY
                    + ", single active consumer " + (singleActiveConsumer ? "on" : "off"));
        }
        Database.recreate();
        Log.info("setup", "table orders created: " + OrderEvent.ORDER + " is new, at sequence 0");
    }
}
