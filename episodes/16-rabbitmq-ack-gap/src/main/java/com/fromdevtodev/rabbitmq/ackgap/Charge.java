package com.fromdevtodev.rabbitmq.ackgap;

/**
 * One line of the card provider's ledger. {@code replayed} is true when the provider did not charge the card again because it
 * had already seen the idempotency key, and answered with the charge it had made before.
 */
record Charge(String id, String orderId, long amountCents, String idempotencyKey, boolean replayed) { }
