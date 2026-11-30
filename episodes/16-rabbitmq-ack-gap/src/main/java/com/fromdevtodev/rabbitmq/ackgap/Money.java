package com.fromdevtodev.rabbitmq.ackgap;

import java.util.Locale;

/** Cents to text, without floating point. */
final class Money {
    private Money() { }

    static String text(long cents) {
        return String.format(Locale.ROOT, "%d.%02d EUR", cents / 100, cents % 100);
    }
}
