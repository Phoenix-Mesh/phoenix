// SPDX-License-Identifier: Apache-2.0

package com.phoenix;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import org.junit.jupiter.api.Test;

class HeadlessModeTest {

    @Test
    void theConsoleRunsUnlessTurnedOffExplicitly() {

        assertTrue(App.consoleEnabled(null));
        assertTrue(App.consoleEnabled(""));
        assertTrue(App.consoleEnabled("true"));
        assertFalse(App.consoleEnabled("false"));
        assertFalse(App.consoleEnabled(" FALSE "));

        IllegalArgumentException invalid = assertThrows(IllegalArgumentException.class,
                () -> App.consoleEnabled("no"));
        assertTrue(invalid.getMessage().contains(App.CONSOLE));
    }

    @Test
    void everyLineGetsAUtcTimestampWithMilliseconds() {

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        PrintStream target = new PrintStream(bytes, true, StandardCharsets.UTF_8);
        Clock clock = Clock.fixed(Instant.parse("2027-01-15T10:00:00Z"), ZoneOffset.UTC);

        PrintStream out = TimestampedOutput.around(target, clock);
        out.printf("[Registry] Node %s -> %s%n", "n1", "OFFLINE");
        out.print("Phoenix Core ");
        out.println("initialized.");

        assertEquals(
                "2027-01-15T10:00:00.000Z [Registry] Node n1 -> OFFLINE" + System.lineSeparator()
                        + "2027-01-15T10:00:00.000Z Phoenix Core initialized."
                        + System.lineSeparator(),
                bytes.toString(StandardCharsets.UTF_8));
    }
}
