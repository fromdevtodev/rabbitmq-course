package com.fromdevtodev.rabbitmq.ordering;

/**
 * Entry point. Run each worker in its own terminal:
 *
 * <pre>
 * setup [--sac false]                                  declare the exchanges and queues (with single active consumer on the work queue if --sac true) and the orders table
 * publish [--first 1] [--count 2]                      publish the events of order ord_1041: seq 1 is paid, seq 2 is cancelled
 * work [--name worker] [--mode naive|checked]          the order worker: manual ack, one message at a time
 *      [--flaky none] [--work-ms 300] [--paid-ms 300] [--limit 0]
 * order                                                print the status of the order and the sequence number of the last event applied (no broker needed)
 * reset                                                delete the queues and exchanges, and drop the table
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
            case "setup" -> Setup.run(Boolean.parseBoolean(options.text("sac", "false")));
            case "publish" -> Publisher.publish(
                    (int) options.number("first", 1),
                    (int) options.number("count", 2));
            case "work" -> OrderWorker.run(
                    options.text("name", "worker"),
                    Mode.parse(options.text("mode", "naive")),
                    options.text("flaky", "none"),
                    options.number("work-ms", 300),
                    options.number("paid-ms", options.number("work-ms", 300)),
                    options.number("limit", 0));
            case "order" -> order();
            case "reset" -> reset();
            // endregion
            default -> {
                System.err.println("Unknown command: " + args[0]);
                usage();
                System.exit(2);
            }
        }
    }

    private static void order() throws java.sql.SQLException {
        Log.info("order", OrderEvent.ORDER + " is " + Database.status(OrderEvent.ORDER) + ", last event #" + Database.lastSeq(OrderEvent.ORDER));
    }

    private static void reset() throws Exception {
        Topology.reset();
        Database.drop();
        Log.info("reset", "table orders dropped");
    }

    private static void usage() {
        System.out.println("""
                Usage: App <command> [--option value ...]

                  setup     [--sac false]                    declare the exchanges and queues and the orders table; --sac true turns on
                                                             single active consumer on the work queue (it cannot be changed afterwards)
                  publish   [--first 1] [--count 2]          publish events of ord_1041, one after the other: 1 is paid, 2 is cancelled
                  work      [--name worker]                  the order worker: manual ack, one message at a time
                            [--mode naive|checked]           apply everything, or run the sequence number check
                            [--flaky none|paid]              paid: the FIRST attempt at a paid event fails (a demo hook)
                            [--work-ms 300]                  how long handling an event takes
                            [--paid-ms 300]                  how long handling a paid event takes (it calls the payment provider)
                            [--limit 0]                      stop after this many deliveries (0: until Ctrl+C)
                  order                                      print the status of ord_1041 and the last sequence number applied
                  reset                                      delete the queues and exchanges, and drop the table

                With Maven:  mvn -q compile exec:java -Dexec.args="work --mode checked"
                """);
    }
}
