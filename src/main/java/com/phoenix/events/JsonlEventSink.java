// SPDX-License-Identifier: Apache-2.0

package com.phoenix.events;

import java.io.IOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.TypeAdapter;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonWriter;

/**
 * Writes events as JSON Lines, format version {@value #FORMAT_VERSION}
 * ({@code docs/event-log.md}).
 *
 * <p>Emitting threads never touch the disk: {@link #emit(String, Map)}
 * stamps the event and offers it to a bounded queue, and one writer thread
 * serialises and writes. When the queue is full the event is dropped and
 * counted; the writer then records the count in a {@code log.dropped} event.
 * Every emitted event, dropped or not, takes a sequence number, so drops are
 * also visible as gaps in {@code seq}.
 *
 * <p>The file is opened for appending: several Core runs can share one file
 * and are told apart by the {@code core} field.
 */
public final class JsonlEventSink implements EventLog {

    public static final int FORMAT_VERSION = 1;

    private static final long IDLE_FLUSH_MILLIS = 200;
    private static final long CLOSE_WAIT_MILLIS = 10_000;

    private final Writer out;
    private final BlockingQueue<Event> queue;
    private final int heartbeatEvery;
    private final Clock clock;
    private final LongSupplier nanos;
    private final String coreId;
    private final Gson gson;
    private final Thread writer;

    private final Object emitLock = new Object();
    private long lastSeq;
    private long pendingDrops;
    private long totalDrops;

    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile boolean draining;
    private boolean writeFailed;

    /**
     * Opens {@code file} for appending, creating it and its directory if
     * needed, and records {@code log.opened}.
     */
    public static JsonlEventSink open(EventLogConfig config, Path file, Clock clock)
            throws IOException {

        Path parent = file.toAbsolutePath().getParent();

        if (parent != null) {
            Files.createDirectories(parent);
        }

        Writer writer = Files.newBufferedWriter(
                file,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND,
                StandardOpenOption.WRITE);

        return new JsonlEventSink(
                writer,
                config.queueCapacity(),
                config.heartbeatEvery(),
                clock,
                System::nanoTime,
                UUID.randomUUID().toString());
    }

    /**
     * Test seam: any writer, clock and monotonic source. Records
     * {@code log.opened}.
     */
    JsonlEventSink(
            Writer out,
            int queueCapacity,
            int heartbeatEvery,
            Clock clock,
            LongSupplier nanos,
            String coreId) {

        if (queueCapacity < 1) {
            throw new IllegalArgumentException("queue capacity must be at least 1");
        }

        this.out = Objects.requireNonNull(out, "out");
        this.queue = new ArrayBlockingQueue<>(queueCapacity);
        this.heartbeatEvery = heartbeatEvery;
        this.clock = Objects.requireNonNull(clock, "clock");
        this.nanos = Objects.requireNonNull(nanos, "nanos");
        this.coreId = Objects.requireNonNull(coreId, "coreId");
        this.gson = new GsonBuilder()
                .serializeNulls()
                .disableHtmlEscaping()
                .registerTypeAdapter(Double.class, new FiniteDouble())
                .create();

        emit("log.opened", EventLog.fields(
                "format", FORMAT_VERSION,
                "heartbeatEvery", heartbeatEvery,
                "queueCapacity", queueCapacity));

        this.writer = new Thread(this::writeLoop, "phoenix-event-log");
        this.writer.setDaemon(true);
        this.writer.start();
    }

    /** Identifies this Core run in every event's {@code core} field. */
    public String coreId() {
        return coreId;
    }

    @Override
    public boolean enabled() {
        return !closed.get();
    }

    @Override
    public int heartbeatEvery() {
        return heartbeatEvery;
    }

    @Override
    public long nanoTime() {
        return nanos.getAsLong();
    }

    @Override
    public void emit(String type, Map<String, ?> fields) {

        if (closed.get()) {
            return;
        }

        stampAndOffer(type, fields);
    }

    private void stampAndOffer(String type, Map<String, ?> fields) {

        long ts = clock.millis();
        long mono = nanos.getAsLong();

        // One lock keeps file order equal to seq order; offer never blocks.
        synchronized (emitLock) {

            Event event = new Event(++lastSeq, ts, mono, type, fields);

            if (!queue.offer(event)) {
                pendingDrops++;
                totalDrops++;
            }
        }
    }

    /**
     * Writes every queued event, records {@code log.closed}, and closes the
     * file. Waits at most ten seconds for the writer.
     */
    @Override
    public void close() {

        if (!closed.compareAndSet(false, true)) {
            return;
        }

        draining = true;

        try {
            writer.join(CLOSE_WAIT_MILLIS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }

        if (writer.isAlive()) {
            System.err.println("[EventLog] writer did not finish within "
                    + CLOSE_WAIT_MILLIS / 1000 + "s; the log may be incomplete");
        }
    }

    private void writeLoop() {

        try {
            while (true) {

                Event event = queue.poll(IDLE_FLUSH_MILLIS, TimeUnit.MILLISECONDS);

                if (event == null) {
                    if (draining && queue.isEmpty()) {
                        break;
                    }
                    flush();
                    continue;
                }

                writeDropNotice();
                write(event);
            }
        } catch (InterruptedException exception) {
            // Stop writing; what was queued is lost, as on any abrupt stop.
            Thread.currentThread().interrupt();
        }

        writeDropNotice();

        long events;
        long drops;

        synchronized (emitLock) {
            events = lastSeq + 1;
            drops = totalDrops;
            lastSeq = events;
        }

        write(new Event(events, clock.millis(), nanos.getAsLong(), "log.closed",
                EventLog.fields("events", events, "dropped", drops)));

        flush();

        try {
            out.close();
        } catch (IOException exception) {
            failed(exception);
        }
    }

    private void writeDropNotice() {

        Event notice = null;

        synchronized (emitLock) {
            if (pendingDrops > 0) {
                notice = new Event(++lastSeq, clock.millis(), nanos.getAsLong(),
                        "log.dropped", EventLog.fields("count", pendingDrops));
                pendingDrops = 0;
            }
        }

        if (notice != null) {
            write(notice);
        }
    }

    private void write(Event event) {

        if (writeFailed) {
            return;
        }

        Map<String, Object> line = new LinkedHashMap<>();
        line.put("v", FORMAT_VERSION);
        line.put("seq", event.seq());
        line.put("ts", event.ts());
        line.put("mono", event.mono());
        line.put("core", coreId);
        line.put("type", event.type());

        if (event.fields() != null) {
            event.fields().forEach(line::putIfAbsent);
        }

        try {
            out.write(gson.toJson(line));
            out.write('\n');
        } catch (IOException | RuntimeException exception) {
            failed(exception);
        }
    }

    private void flush() {

        if (writeFailed) {
            return;
        }

        try {
            out.flush();
        } catch (IOException exception) {
            failed(exception);
        }
    }

    /** Keeps draining, so emitters never block, but writes nothing more. */
    private void failed(Exception exception) {

        if (!writeFailed) {
            writeFailed = true;
            System.err.println("[EventLog] writing failed, no further events are written: "
                    + exception);
        }
    }

    private record Event(
            long seq,
            long ts,
            long mono,
            String type,
            Map<String, ?> fields
    ) {}

    /** JSON has no NaN or infinity: a value that cannot be computed is null. */
    private static final class FiniteDouble extends TypeAdapter<Double> {

        @Override
        public void write(JsonWriter out, Double value) throws IOException {
            if (value == null || value.isNaN() || value.isInfinite()) {
                out.nullValue();
            } else {
                out.value(value.doubleValue());
            }
        }

        @Override
        public Double read(JsonReader in) {
            throw new UnsupportedOperationException("write-only");
        }
    }
}
