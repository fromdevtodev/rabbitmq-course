package com.fromdevtodev.rabbitmq.ackgap;

/**
 * Entry point. Run each command in its own terminal:
 *
 * <pre>
 * setup                                       declare the queue payments.charge
 * publish [--count 1] [--first 1]             the order service: publish payment requests and go away
 * work [--name payment-worker] [options]      the payment worker, with the ack before or after the work and an optional crash
 * ledger                                      print what the card provider and the payment store hold
 * reset                                       delete the queue and empty the ledger and the store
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
            case "publish" -> Publisher.publish(options.number("count", 1), options.number("first", 1));
            case "work" -> PaymentWorker.run(
                    options.text("name", "payment-worker"),
                    AckOrder.parse(options.text("ack", "after-work")),
                    CrashPoint.parse(options.text("crash", "none")),
                    options.text("idempotency-key", "off").equalsIgnoreCase("on"),
                    options.number("charge-ms", 2_000),
                    options.number("limit", 0));
            case "ledger" -> Ledger.print();
            case "reset" -> Topology.reset();
            // endregion
            default -> {
                System.err.println("Unknown command: " + args[0]);
                usage();
                System.exit(2);
            }
        }
    }

    private static void usage() {
        System.out.println("""
                Usage: App <command> [--option value ...]

                  setup                                        declare the queue payments.charge
                  publish  [--count 1] [--first 1]             publish payment requests (evt_0001, ...) and exit
                  work     [--name payment-worker]             the payment worker; the name shows up in the management UI
                           [--ack after-work]                  after-work: charge, save, then ack (the safe place)
                                                               before-work: ack first, then charge and save
                           [--crash none]                      none | after-save | after-ack: where the worker dies
                           [--idempotency-key off]             on: the charge carries the key pay-<order>, the same on every delivery
                           [--charge-ms 2000]                  how long the call to the card provider takes
                           [--limit 0]                         stop after N messages (0 = until Ctrl+C)
                  ledger                                       what the card provider and the payment store hold
                  reset                                        delete the queue, empty the ledger and the store

                With Maven:  mvn -q compile exec:java -Dexec.args="work --crash after-save"
                """);
    }
}
