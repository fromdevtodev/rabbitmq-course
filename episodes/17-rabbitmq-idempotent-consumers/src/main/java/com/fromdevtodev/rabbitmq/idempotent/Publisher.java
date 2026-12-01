package com.fromdevtodev.rabbitmq.idempotent;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import java.io.IOException;
import java.util.concurrent.TimeoutException;

/**
 * The producer, {@code order-service}: it publishes {@code count} orders, numbered from {@code first}, and each order {@code copies}
 * times.
 *
 * <p>{@code copies} 2 makes the program publish the same event twice, with the same event ID: it stands for a producer that sent the
 * order, never received the broker's confirmation, and sent it again (the Reliability Guide names this case). The program does not
 * run a real network failure, and the log says so. Publisher confirms themselves are another episode.
 */
final class Publisher {
    private Publisher() { }

    // region readme:publish
    static void publish(long first, long count, int copies) throws IOException, TimeoutException {
        try (Connection connection = Topology.connect("order-service");
             Channel channel = connection.createChannel()) {
            Topology.declare(channel);
            for (long seq = first; seq < first + count; seq++) {
                OrderEvent event = OrderEvent.of(seq);
                for (int copy = 1; copy <= copies; copy++) {
                    channel.basicPublish(Topology.EXCHANGE, Topology.ROUTING_KEY, properties(event), EventJson.toBytes(event));
                    Log.info("order-service", "published " + event.eventId() + " (" + event.orderId() + ")"
                            + (copies > 1 ? ", copy " + copy + " of " + copies + (copy > 1 ? " (a retry, simulated)" : "") : ""));
                }
            }
        }
    }
    // endregion

    private static AMQP.BasicProperties properties(OrderEvent event) {
        return new AMQP.BasicProperties.Builder()
                .contentType("application/json")
                .messageId(event.eventId())
                .deliveryMode(2)
                .build();
    }
}
