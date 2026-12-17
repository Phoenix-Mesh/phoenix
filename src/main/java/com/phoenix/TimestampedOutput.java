// SPDX-License-Identifier: Apache-2.0

package com.phoenix;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Objects;

/**
 * Prefixes every line written to a stream with the time it was completed,
 * in UTC with milliseconds, for example
 * {@code 2027-01-15T10:00:00.123Z [Registry] Node registered: ...}.
 *
 * <p>Used for standard output and standard error when Core runs without its
 * console, so logs from a service or an experiment can be lined up with the
 * event log's {@code ts}.
 */
final class TimestampedOutput extends OutputStream {

    private static final DateTimeFormatter FORMAT =
            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private final PrintStream target;
    private final Clock clock;
    private final ByteArrayOutputStream line = new ByteArrayOutputStream();

    private TimestampedOutput(PrintStream target, Clock clock) {
        this.target = Objects.requireNonNull(target, "target");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** A print stream that writes timestamped lines to {@code target}. */
    static PrintStream around(PrintStream target, Clock clock) {
        return new PrintStream(new TimestampedOutput(target, clock), true, StandardCharsets.UTF_8);
    }

    @Override
    public synchronized void write(int b) {

        if (b == '\n') {
            emitLine();
        } else if (b != '\r') {
            line.write(b);
        }
    }

    @Override
    public synchronized void write(byte[] bytes, int offset, int length) {
        for (int i = offset; i < offset + length; i++) {
            write(bytes[i]);
        }
    }

    /** Lines are written whole; a partial line waits for its end. */
    @Override
    public synchronized void flush() {
        target.flush();
    }

    @Override
    public synchronized void close() {
        if (line.size() > 0) {
            emitLine();
        }
        target.flush();
    }

    private void emitLine() {
        String text = line.toString(StandardCharsets.UTF_8);
        line.reset();
        target.println(FORMAT.format(clock.instant()) + " " + text);
    }
}
