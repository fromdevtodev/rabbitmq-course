package com.fromdevtodev.rabbitmq.retries;

import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Entry point. Run the worker and the watcher, each in its own terminal:
 *
 * <pre>
 * setup                                                    declare the exchanges, the three queues and the bindings
 * publish [--first 1] [--count 3] [--bad 2]                publish orders; the event numbers in --bad have no email address
 * work [--max-attempts 3] [--retry-invalid false]          the email worker: one message at a time, manual ack, the retry policy
 *      [--provider-fails evt_0004=2] [--work-ms 700]
 * watch-parking [--interval-ms 500]                        raise an ALERT line when the parking queue gets a new message
 * explain [--failure invalid-order] [--attempt 1]          the answer the policy gives (no broker needed)
 *         [--max-attempts 3] [--retry-invalid false]
 * reset                                                    delete the queues and the exchanges
 * </pre>
 */
public final class App {
    private App() { }

    public static void main(String[] args) throws Exception {
        if (args.length == 0 || args[0].equals("--help") || args[0].equals("help")) {
            usage();
            return;
        }
        Args options = new Args(args, 1);
        // region readme:commands
        switch (args[0]) {
            case "setup" -> Setup.run();
            case "publish" -> Publisher.publish(
                    options.number("first", 1),
                    options.number("count", 3),
                    numbers(options.text("bad", "2")));
            case "work" -> EmailWorker.run(
                    options.text("name", "email-worker"),
                    policy(options),
                    MailProvider.parse(options.text("provider-fails", "")),
                    options.number("work-ms", 700),
                    options.number("max-deliveries", 0));
            case "watch-parking" -> ParkingWatcher.run(options.number("interval-ms", 500));
            case "explain" -> explain(options);
            case "reset" -> Topology.reset();
            // endregion
            default -> {
                System.err.println("Unknown command: " + args[0]);
                usage();
                System.exit(2);
            }
        }
    }

    private static Rules.Policy policy(Args options) {
        return new Rules.Policy((int) options.number("max-attempts", 3), Boolean.parseBoolean(options.text("retry-invalid", "false")));
    }

    private static Set<Long> numbers(String commaSeparated) {
        return Arrays.stream(commaSeparated.split(","))
                .map(String::trim).filter(text -> !text.isEmpty()).map(Long::parseLong).collect(Collectors.toSet());
    }

    private static void explain(Args options) {
        Rules.Failure failure = Rules.Failure.valueOf(options.text("failure", "invalid-order").toUpperCase().replace('-', '_'));
        int attempt = (int) options.number("attempt", 1);
        Rules.Policy policy = policy(options);
        Rules.Outcome outcome = Rules.decide(failure, attempt, policy);
        System.out.println(failure.reason() + ", attempt " + attempt + " -> " + outcome
                + (outcome == Rules.Outcome.PARK ? " (" + Rules.parkedBecause(failure, attempt, policy) + ")" : ""));
    }

    private static void usage() {
        System.out.println("""
                Usage: App <command> [--option value ...]

                  setup                                      declare the exchanges orders and orders.retry, the three queues and the bindings
                  publish   [--first 1] [--count 3]          how many orders, and the number of the first (evt_0001 / ord_1041, ...)
                            [--bad 2]                        the event numbers published WITHOUT an email address (comma separated; "" for none)
                  work      [--name email-worker]            the email worker: manual ack, one message at a time
                            [--max-attempts 3]               attempts before the message is parked (0: no limit, the anti-pattern)
                            [--retry-invalid false]          true: an order with no email address is retried like any other failure
                            [--provider-fails evt_0004=2]    the fake mail provider answers 503 to the first N attempts of an event
                            [--work-ms 700]                  how long "sending the email" takes
                            [--max-deliveries 0]             stop after this many deliveries (0: until Ctrl+C)
                  watch-parking [--interval-ms 500]          look at the parking queue; one ALERT line per new parked message
                  explain   [--failure invalid-order|provider-down|none] [--attempt 1] [--max-attempts 3] [--retry-invalid false]
                  reset                                      delete the three queues and the two exchanges

                With Maven:  mvn -q compile exec:java -Dexec.args="work --max-attempts 3"
                """);
    }
}
