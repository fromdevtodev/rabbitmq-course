package com.fromdevtodev.rabbitmq.ackgap;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/**
 * A pretend card provider. Charging the card appends one line to a ledger file, which is the only record of money moving.
 * Nothing real is charged.
 *
 * <p>It optionally supports an <em>idempotency key</em>: if it has already seen a key, it returns the charge it made then and
 * does not charge again. Real providers differ: some support such a key, some do not, and a key is usually remembered for a
 * limited time. This fake keeps it for ever.
 *
 * <p>Each call opens the file, so two worker processes see each other's charges. It is not safe for two calls at the same
 * moment, which the demos never make; that case is discussed in the README.
 */
final class CardProvider {
    private static final String FILE = "card-provider.ledger";
    private final Path ledger;

    CardProvider(Path dataDir) {
        this.ledger = dataDir.resolve(FILE);
    }

    /** Charges {@code amountCents} to the card of {@code orderId}. {@code idempotencyKey} may be null: no protection then. */
    // region readme:charge
    synchronized Charge charge(String orderId, long amountCents, String idempotencyKey, long latencyMillis) {
        sleep(latencyMillis);  // the network call to the provider
        List<Charge> existing = all();
        if (idempotencyKey != null) {
            for (Charge earlier : existing) {
                if (idempotencyKey.equals(earlier.idempotencyKey())) {
                    Log.info("card-provider", "key " + idempotencyKey + " was already used: returning "
                            + earlier.id() + ", no new charge");
                    return new Charge(earlier.id(), earlier.orderId(), earlier.amountCents(), idempotencyKey, true);
                }
            }
        }
        Charge charge = new Charge(String.format("ch_%04d", existing.size() + 1), orderId, amountCents, idempotencyKey, false);
        append(charge);
        Log.info("card-provider", "charged " + orderId + " " + Money.text(amountCents) + " -> " + charge.id());
        return charge;
    }
    // endregion

    /** Every charge in the ledger, oldest first. */
    List<Charge> all() {
        List<Charge> charges = new ArrayList<>();
        if (!Files.exists(ledger)) {
            return charges;
        }
        try {
            for (String line : Files.readAllLines(ledger)) {
                if (line.isBlank()) {
                    continue;
                }
                String[] f = line.split("\\|", -1);
                charges.add(new Charge(f[0], f[1], Long.parseLong(f[2]), f[3].isEmpty() ? null : f[3], false));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return charges;
    }

    /** How many times the card of this order was charged. */
    long chargesFor(String orderId) {
        return all().stream().filter(c -> c.orderId().equals(orderId)).count();
    }

    /** Empties the ledger, so a demo starts from nothing. */
    void clear() {
        try {
            Files.deleteIfExists(ledger);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void append(Charge charge) {
        try {
            Files.createDirectories(ledger.getParent());
            String line = String.join("|", charge.id(), charge.orderId(), Long.toString(charge.amountCents()),
                    charge.idempotencyKey() == null ? "" : charge.idempotencyKey()) + System.lineSeparator();
            Files.writeString(ledger, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(Math.max(0, millis));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
