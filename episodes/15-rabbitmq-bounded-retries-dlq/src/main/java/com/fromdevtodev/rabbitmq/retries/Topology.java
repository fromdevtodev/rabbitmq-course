package com.fromdevtodev.rabbitmq.retries;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import java.io.IOException;
import java.util.Map;
import java.util.concurrent.TimeoutException;

/**
 * The RabbitMQ objects of this episode, all classic queues declared explicitly:
 *
 * <ul>
 *   <li>the direct exchange {@code orders} and the work queue {@code notifications.email} (key {@code order.created});</li>
 *   <li>the work queue's dead-letter exchange {@code orders.retry} and the retry queue {@code notifications.email.retry}, whose
 *       message TTL is two seconds and which dead-letters back to {@code orders} (episodes 13 and 14);</li>
 *   <li>the parking queue {@code notifications.email.parking}: nothing is bound to it, the worker publishes there directly.</li>
 * </ul>
 */
final class Topology {
    static final String EXCHANGE = "orders";
    static final String RETRY_EXCHANGE = "orders.retry";
    static final String QUEUE = "notifications.email";
    static final String RETRY_QUEUE = "notifications.email.retry";
    static final String PARKING_QUEUE = "notifications.email.parking";
    static final String ROUTING_KEY = "order.created";
    static final int RETRY_DELAY_MS = 2_000;

    private Topology() { }

    // region readme:topology
    static void declare(Channel channel) throws IOException {
        channel.exchangeDeclare(EXCHANGE, BuiltinExchangeType.DIRECT, true);
        channel.exchangeDeclare(RETRY_EXCHANGE, BuiltinExchangeType.DIRECT, true);

        // the work queue: a message the worker rejects without requeue is dead-lettered to the retry exchange
        channel.queueDeclare(QUEUE, true, false, false,
                Map.of("x-queue-type", "classic", "x-dead-letter-exchange", RETRY_EXCHANGE));
        channel.queueBind(QUEUE, EXCHANGE, ROUTING_KEY);

        // the retry queue: it holds a message for two seconds, then dead-letters it back to the work queue through `orders`
        channel.queueDeclare(RETRY_QUEUE, true, false, false,
                Map.of("x-queue-type", "classic", "x-message-ttl", RETRY_DELAY_MS, "x-dead-letter-exchange", EXCHANGE));
        channel.queueBind(RETRY_QUEUE, RETRY_EXCHANGE, ROUTING_KEY);

        // the parking queue: an ordinary queue; the worker publishes to it, and a person looks at it
        channel.queueDeclare(PARKING_QUEUE, true, false, false, Map.of("x-queue-type", "classic"));
    }
    // endregion

    static Connection connect(String connectionName) throws IOException, TimeoutException {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(setting("RABBITMQ_HOST", "localhost"));
        factory.setPort(Integer.parseInt(setting("RABBITMQ_PORT", "5672")));
        factory.setUsername(setting("RABBITMQ_USERNAME", "guest"));
        factory.setPassword(setting("RABBITMQ_PASSWORD", "guest"));
        factory.setVirtualHost(setting("RABBITMQ_VHOST", "/"));
        factory.setConnectionTimeout(5_000);
        // The connection name shows up in the management UI and in `rabbitmqctl list_connections name`.
        return factory.newConnection(connectionName);
    }

    /** Deletes the three queues and the two exchanges (and with them the bindings and every message). */
    static void reset() throws IOException, TimeoutException {
        try (Connection connection = connect("reset");
             Channel channel = connection.createChannel()) {
            channel.queueDelete(QUEUE);
            channel.queueDelete(RETRY_QUEUE);
            channel.queueDelete(PARKING_QUEUE);
            channel.exchangeDelete(EXCHANGE);
            channel.exchangeDelete(RETRY_EXCHANGE);
            Log.info("reset", "the three queues and the two exchanges were deleted");
        }
    }

    private static String setting(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }
}
