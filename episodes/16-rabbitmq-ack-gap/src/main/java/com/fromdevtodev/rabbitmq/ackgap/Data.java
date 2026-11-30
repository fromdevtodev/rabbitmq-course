package com.fromdevtodev.rabbitmq.ackgap;

import java.nio.file.Path;

/**
 * Where the two pretend external systems keep their records: the card provider's ledger and the worker's own result store.
 * They are plain files so that a second worker process, started after the first one died, sees what the first one did.
 */
final class Data {
    private Data() { }

    static Path dir() {
        String value = System.getenv("ACK_GAP_DATA_DIR");
        return Path.of(value == null || value.isBlank() ? "data" : value);
    }
}
