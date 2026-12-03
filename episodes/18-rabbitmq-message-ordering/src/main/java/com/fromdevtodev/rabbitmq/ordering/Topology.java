package com.fromdevtodev.rabbitmq.ordering;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeoutException;

/**
 * The RabbitMQ objects of this episode: the direct exchange {@code orders}, the work queue {@code orders.status} with one binding
 * (key {@code order.event}), and the retry path of episodes 14 and 15: a retry exchange, a retry queue whose messages wait
 * {@link #RETRY_DELAY_MS} ms and are then dead-lettered back to {@code orders}, and a parking queue.
 *
 * <p>The work queue can be declared with the argument {@code x-single-active-consumer}. Only {@link #declare} sets it, and only
 * {@code setup} calls that: a queue's arguments cannot change after it is declared (declaring it again with other arguments is
 * refused), so the publisher and the workers only check that the queue exists.
 */
final class Topology {
    static final String EXCHANGE = "orders";
    static final String RETRY_EXCHANGE = "orders.retry";
    static final String QUEUE = "orders.status";
    static final String RETRY_QUEUE = "orders.status.retry";
    static final String PARKING_QUEUE = "orders.status.parking";
    static final String ROUTING_KEY = "order.event";
    static final int RETRY_DELAY_MS = 2_000;

    private Topology() { }

    // region readme:topology
    static void declare(Channel channel, boolean singleActiveConsumer) throws IOException {
        channel.exchangeDeclare(EXCHANGE, BuiltinExchangeType.DIRECT, true);
        channel.exchangeDeclare(RETRY_EXCHANGE, BuiltinExchangeType.DIRECT, true);

        Map<String, Object> work = new HashMap<>();
        work.put("x-queue-type", "classic");
        work.put("x-dead-letter-exchange", RETRY_EXCHANGE);              // a rejected message goes to the retry path
        if (singleActiveConsumer) {
            work.put("x-single-active-consumer", true);                  // one consumer receives; the others wait
        }
        channel.queueDeclare(QUEUE, true, false, false, work);
        channel.queueBind(QUEUE, EXCHANGE, ROUTING_KEY);

        channel.queueDeclare(RETRY_QUEUE, true, false, false, Map.of(
                "x-queue-type", "classic",
                "x-message-ttl", RETRY_DELAY_MS,                         // wait here ...
                "x-dead-letter-exchange", EXCHANGE));                    // ... and then go back to the work queue
        channel.queueBind(RETRY_QUEUE, RETRY_EXCHANGE, ROUTING_KEY);

        channel.queueDeclare(PARKING_QUEUE, true, false, false, Map.of("x-queue-type", "classic"));
    }
    // endregion

    /** Fails with a clear message when {@code setup} has not been run (a passive declare never changes or creates anything). */
    static void require(Channel channel) throws IOException {
        try {
            channel.queueDeclarePassive(QUEUE);
        } catch (IOException missing) {
            throw new IllegalStateException("the queue '" + QUEUE + "' does not exist: run 'setup' first", missing);
        }
    }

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

    /** Deletes the queues and the exchanges (and with them the bindings and every message), so an experiment starts from nothing. */
    static void reset() throws IOException, TimeoutException {
        try (Connection connection = connect("reset");
             Channel channel = connection.createChannel()) {
            channel.queueDelete(QUEUE);
            channel.queueDelete(RETRY_QUEUE);
            channel.queueDelete(PARKING_QUEUE);
            channel.exchangeDelete(EXCHANGE);
            channel.exchangeDelete(RETRY_EXCHANGE);
            Log.info("reset", "queues and exchanges deleted");
        }
    }

    private static String setting(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }
}
