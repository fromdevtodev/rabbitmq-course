package com.fromdevtodev.rabbitmq.ordering;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import java.io.IOException;
import java.util.concurrent.TimeoutException;

/**
 * The producer, {@code order-service}: it publishes {@code count} events of the order, numbered from {@code first}, one after the other
 * on ONE channel, so they enter the queue in that order. (Publishing from several channels would interleave them: not shown here.)
 *
 * <p>Publisher confirms are another episode; this program does not wait for them.
 */
final class Publisher {
    private Publisher() { }

    // region readme:publish
    static void publish(int first, int count) throws IOException, TimeoutException {
        try (Connection connection = Topology.connect("order-service");
             Channel channel = connection.createChannel()) {
            Topology.require(channel);
            for (int seq = first; seq < first + count; seq++) {
                OrderEvent event = OrderEvent.of(seq);
                channel.basicPublish(Topology.EXCHANGE, Topology.ROUTING_KEY, properties(event), EventJson.toBytes(event));
                Log.info("order-service", "published " + event.eventId() + ": " + event.type() + " #" + event.seq());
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
