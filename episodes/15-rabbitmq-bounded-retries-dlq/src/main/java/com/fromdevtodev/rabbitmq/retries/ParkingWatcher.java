package com.fromdevtodev.rabbitmq.retries;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import java.io.IOException;
import java.util.concurrent.TimeoutException;

/**
 * The alert. It looks at the parking queue every {@code intervalMillis} and raises one ALERT line each time the number of parked
 * messages is higher than the last number it alerted about. In a real system the line would be a page, a chat message or a metric
 * with a rule on it: a parking queue nobody watches is only a slower way to lose messages.
 */
final class ParkingWatcher {
    private ParkingWatcher() { }

    static void run(long intervalMillis) throws IOException, TimeoutException, InterruptedException {
        try (Connection connection = Topology.connect("parking-watcher");
             Channel channel = connection.createChannel()) {
            Topology.declare(channel);
            Log.info("parking-watcher", "watching '" + Topology.PARKING_QUEUE + "' every " + intervalMillis + " ms (Ctrl+C to stop)");
            long alertedAbout = 0;
            while (true) {
                long parked = channel.messageCount(Topology.PARKING_QUEUE);
                if (shouldAlert(parked, alertedAbout)) {
                    Log.info("parking-watcher", "ALERT " + Topology.PARKING_QUEUE + " holds " + parked + " message(s)");
                }
                alertedAbout = parked;
                Thread.sleep(intervalMillis);
            }
        }
    }

    // region readme:alert
    /** Alert when there are more parked messages than the last time we looked: a person has something new to read. */
    static boolean shouldAlert(long parked, long alertedAbout) {
        return parked > alertedAbout;
    }
    // endregion
}
