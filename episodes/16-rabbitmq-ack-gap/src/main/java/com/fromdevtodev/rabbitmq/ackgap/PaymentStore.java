package com.fromdevtodev.rabbitmq.ackgap;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

/**
 * The worker's own records: "the result is saved". One line per order, {@code ord_1001|PAID|ch_0001}. In a real service this
 * would be a database row; a file keeps the project small and lets a second worker process read what the first one saved.
 */
final class PaymentStore {
    private static final String FILE = "payments.store";
    private final Path file;

    PaymentStore(Path dataDir) {
        this.file = dataDir.resolve(FILE);
    }

    // region readme:save
    synchronized void markPaid(String orderId, String chargeId) {
        try {
            Files.createDirectories(file.getParent());
            Files.writeString(file, orderId + "|PAID|" + chargeId + System.lineSeparator(),
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        Log.info("payment-store", "saved: " + orderId + " PAID by " + chargeId);
    }
    // endregion

    /** The saved lines, oldest first. */
    List<String> lines() {
        try {
            return Files.exists(file) ? Files.readAllLines(file) : List.of();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    void clear() {
        try {
            Files.deleteIfExists(file);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
