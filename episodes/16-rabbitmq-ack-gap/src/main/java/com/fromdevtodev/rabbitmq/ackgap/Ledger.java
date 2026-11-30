package com.fromdevtodev.rabbitmq.ackgap;

import java.util.List;

/** The {@code ledger} command: what the card provider and the payment store hold, in one screen. */
final class Ledger {
    private Ledger() { }

    static void print() {
        CardProvider provider = new CardProvider(Data.dir());
        PaymentStore store = new PaymentStore(Data.dir());
        List<Charge> charges = provider.all();
        System.out.println("card provider ledger");
        if (charges.isEmpty()) {
            System.out.println("  (no charges)");
        }
        for (Charge charge : charges) {
            System.out.printf("  %s  %s  %s%n", charge.id(), charge.orderId(), Money.text(charge.amountCents()));
        }
        System.out.println("payment store");
        if (store.lines().isEmpty()) {
            System.out.println("  (no results saved)");
        }
        for (String line : store.lines()) {
            System.out.println("  " + line.replace('|', ' '));
        }
        String order = PaymentRequest.of(1).orderId();
        System.out.println("charges for " + order + ": " + provider.chargesFor(order));
    }
}
