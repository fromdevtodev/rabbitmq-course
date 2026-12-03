package com.fromdevtodev.rabbitmq.ordering;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Delivery;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeoutException;

/**
 * Parks a message: copies it into the parking queue, with the reason in its headers, and waits for the broker to confirm the write.
 * The caller acknowledges the original only AFTER this returns (the same rule as in episode 15).
 */
final class Parking {
    private Parking() { }

    static void park(Channel channel, Delivery delivery, String because, int attempt) throws IOException {
        Map<String, Object> headers = new HashMap<>();
        headers.put("x-parked-reason", because);
        headers.put("x-parked-attempt", attempt);
        AMQP.BasicProperties properties = new AMQP.BasicProperties.Builder()
                .contentType(delivery.getProperties().getContentType())
                .messageId(delivery.getProperties().getMessageId())
                .deliveryMode(2)
                .headers(headers)
                .build();
        // The default exchange routes by queue name: the routing key IS the name of the parking queue.
        channel.basicPublish("", Topology.PARKING_QUEUE, properties, delivery.getBody());
        try {
            channel.waitForConfirmsOrDie(5_000);
        } catch (InterruptedException | TimeoutException e) {
            throw new IOException("the parking write was not confirmed: " + e, e);
        }
    }
}
