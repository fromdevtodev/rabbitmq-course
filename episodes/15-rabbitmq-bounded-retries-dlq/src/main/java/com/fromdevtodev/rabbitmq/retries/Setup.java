package com.fromdevtodev.rabbitmq.retries;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import java.io.IOException;
import java.util.concurrent.TimeoutException;

/** Declares the starting point of every experiment: two exchanges, three queues and their bindings. */
final class Setup {
    private Setup() { }

    static void run() throws IOException, TimeoutException {
        try (Connection connection = Topology.connect("setup");
             Channel channel = connection.createChannel()) {
            Topology.declare(channel);
            Log.info("setup", "work queue '" + Topology.QUEUE + "', retry queue '" + Topology.RETRY_QUEUE + "' ("
                    + Topology.RETRY_DELAY_MS + " ms) and parking queue '" + Topology.PARKING_QUEUE + "' are declared");
        }
    }
}
