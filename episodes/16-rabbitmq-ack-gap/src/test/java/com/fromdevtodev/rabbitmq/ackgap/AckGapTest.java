package com.fromdevtodev.rabbitmq.ackgap;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** No broker needed: these cover the pieces of the project that do not talk to RabbitMQ. */
class AckGapTest {

    // region readme:test
    @Test
    void withoutAKeyTheSameOrderIsChargedTwice(@TempDir Path dir) {
        CardProvider provider = new CardProvider(dir);
        provider.charge("ord_1001", 4_990, null, 0);
        provider.charge("ord_1001", 4_990, null, 0);  // the redelivery: the same work, run again
        assertEquals(2, provider.chargesFor("ord_1001"));
    }

    @Test
    void withTheSameKeyTheSecondCallReturnsTheFirstCharge(@TempDir Path dir) {
        CardProvider provider = new CardProvider(dir);
        Charge first = provider.charge("ord_1001", 4_990, "pay-ord_1001", 0);
        Charge second = provider.charge("ord_1001", 4_990, "pay-ord_1001", 0);
        assertFalse(first.replayed());
        assertTrue(second.replayed());
        assertEquals(first.id(), second.id());
        assertEquals(1, provider.chargesFor("ord_1001"));
    }
    // endregion

    @Test
    void aDifferentKeyIsADifferentCharge(@TempDir Path dir) {
        CardProvider provider = new CardProvider(dir);
        provider.charge("ord_1001", 4_990, "pay-ord_1001", 0);
        provider.charge("ord_1002", 4_990, "pay-ord_1002", 0);
        assertEquals(2, provider.all().size());
        assertEquals(1, provider.chargesFor("ord_1002"));
    }

    @Test
    void aSecondProviderObjectSeesWhatTheFirstOneDid(@TempDir Path dir) {
        new CardProvider(dir).charge("ord_1001", 4_990, null, 0);
        assertEquals(1, new CardProvider(dir).chargesFor("ord_1001"));  // another process, in the demos
    }

    @Test
    void clearEmptiesTheLedger(@TempDir Path dir) {
        CardProvider provider = new CardProvider(dir);
        provider.charge("ord_1001", 4_990, null, 0);
        provider.clear();
        assertEquals(0, provider.all().size());
    }

    @Test
    void theResultIsSavedPerOrder(@TempDir Path dir) {
        PaymentStore store = new PaymentStore(dir);
        store.markPaid("ord_1001", "ch_0001");
        assertEquals(java.util.List.of("ord_1001|PAID|ch_0001"), store.lines());
    }

    @Test
    void ackOrdersAndCrashPointsAreParsed() {
        assertSame(AckOrder.AFTER_WORK, AckOrder.parse("after-work"));
        assertSame(AckOrder.BEFORE_WORK, AckOrder.parse("BEFORE-WORK"));
        assertThrows(IllegalArgumentException.class, () -> AckOrder.parse("whenever"));
        assertSame(CrashPoint.NONE, CrashPoint.parse("none"));
        assertSame(CrashPoint.AFTER_SAVE, CrashPoint.parse("after-save"));
        assertSame(CrashPoint.AFTER_ACK, CrashPoint.parse("After-Ack"));
        assertThrows(IllegalArgumentException.class, () -> CrashPoint.parse("never"));
    }

    @Test
    void messagesAreNumberedInPublishingOrder() {
        assertEquals("evt_0001", PaymentRequest.of(1).eventId());
        assertEquals("ord_1001", PaymentRequest.of(1).orderId());
        assertEquals("49.90 EUR", PaymentRequest.of(3).amountText());
        assertEquals(PaymentRequest.TYPE, PaymentRequest.of(3).type());
    }

    @Test
    void theRequestSurvivesTheTripThroughBytes() throws IOException {
        PaymentRequest request = PaymentRequest.of(4);
        assertEquals(request, EventJson.fromBytes(EventJson.toBytes(request)));
    }

    @Test
    void workerOptionsAreParsedAndDefaulted() {
        Args args = new Args(new String[] {"work", "--name", "payment-worker-1", "--ack", "before-work", "--crash", "after-ack"}, 1);
        assertEquals("payment-worker-1", args.text("name", "payment-worker"));
        assertEquals(AckOrder.BEFORE_WORK, AckOrder.parse(args.text("ack", "after-work")));
        assertEquals(CrashPoint.AFTER_ACK, CrashPoint.parse(args.text("crash", "none")));
        assertEquals(2_000, args.number("charge-ms", 2_000));
    }

    @Test
    void anOptionWithoutAValueIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> new Args(new String[] {"publish", "--count"}, 1));
    }
}
