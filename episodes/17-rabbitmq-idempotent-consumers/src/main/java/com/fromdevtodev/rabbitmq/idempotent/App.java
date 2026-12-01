package com.fromdevtodev.rabbitmq.idempotent;

/**
 * Entry point. Run the worker in its own terminal:
 *
 * <pre>
 * setup                                                declare the exchange orders, the queue loyalty.points, the binding and the two empty tables
 * publish [--first 1] [--count 1] [--copies 1]         publish orders; --copies 2 publishes each one twice, like a producer that retried
 * work [--name points-worker] [--mode atomic]          the points worker: manual ack, one message at a time
 *      [--crash none] [--work-ms 500] [--limit 0]
 * balance                                              print the points of the customer and the rows of the inbox (no broker needed)
 * reset                                                delete the queue and the exchange, and drop the two tables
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
                    options.number("count", 1),
                    (int) options.number("copies", 1));
            case "work" -> PointsWorker.run(
                    options.text("name", "points-worker"),
                    Mode.parse(options.text("mode", "atomic")),
                    Crash.parse(options.text("crash", "none")),
                    options.number("work-ms", 500),
                    options.number("limit", 0));
            case "balance" -> balance();
            case "reset" -> reset();
            // endregion
            default -> {
                System.err.println("Unknown command: " + args[0]);
                usage();
                System.exit(2);
            }
        }
    }

    private static void balance() throws java.sql.SQLException {
        Log.info("balance", OrderEvent.CUSTOMER + " points " + Database.points(OrderEvent.CUSTOMER) + ", inbox rows " + Database.inboxRows());
    }

    private static void reset() throws Exception {
        Topology.reset();
        Database.drop();
        Log.info("reset", "tables inbox and loyalty_balance dropped");
    }

    private static void usage() {
        System.out.println("""
                Usage: App <command> [--option value ...]

                  setup                                      declare the exchange orders, the queue loyalty.points, the binding and the two empty tables
                  publish   [--first 1] [--count 1]          how many orders, and the number of the first (evt_0001 / ord_1041, ...)
                            [--copies 1]                     publish each order this many times (2: a producer that retried)
                  work      [--name points-worker]           the points worker: manual ack, one message at a time
                            [--mode naive|marker-first|atomic]   which version of the database logic runs
                            [--crash none|after-marker|after-commit]   where the demo kills the worker (a demo hook, not part of the pattern)
                            [--work-ms 500]                  how long \"computing the points\" takes
                            [--limit 0]                      stop after this many acknowledged deliveries (0: until Ctrl+C)
                  balance                                    print the points of cus_77 and the number of rows in the inbox
                  reset                                      delete the queue and the exchange, and drop the two tables

                With Maven:  mvn -q compile exec:java -Dexec.args="work --mode atomic"
                """);
    }
}
