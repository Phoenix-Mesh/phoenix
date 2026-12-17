// SPDX-License-Identifier: Apache-2.0

package com.phoenix.events;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.StringWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

class JsonlEventSinkTest {

    private static final Clock CLOCK =
            Clock.fixed(Instant.parse("2027-01-15T10:00:00Z"), ZoneOffset.UTC);

    @TempDir
    Path dir;

    static List<JsonObject> lines(String text) {
        return text.lines()
                .map(line -> JsonParser.parseString(line).getAsJsonObject())
                .toList();
    }

    static List<JsonObject> lines(Path file) throws IOException {
        return lines(Files.readString(file, StandardCharsets.UTF_8));
    }

    @Test
    void writesOneObjectPerLineWithTheCommonFieldsFirst() {

        StringWriter out = new StringWriter();
        AtomicLong mono = new AtomicLong(1_000);

        JsonlEventSink sink = new JsonlEventSink(
                out, 16, 3, CLOCK, () -> mono.addAndGet(10), "core-1");

        sink.emit("node.state", EventLog.fields(
                "node", "n1", "from", "ONLINE", "to", "DEGRADED", "cause", "heartbeat-stale"));
        sink.close();

        List<JsonObject> lines = lines(out.toString());

        assertEquals(List.of("log.opened", "node.state", "log.closed"),
                lines.stream().map(line -> line.get("type").getAsString()).toList());

        JsonObject state = lines.get(1);
        assertEquals(List.of("v", "seq", "ts", "mono", "core", "type", "node", "from", "to", "cause"),
                List.copyOf(state.keySet()));
        assertEquals(JsonlEventSink.FORMAT_VERSION, state.get("v").getAsInt());
        assertEquals(2, state.get("seq").getAsLong());
        assertEquals(CLOCK.millis(), state.get("ts").getAsLong());
        assertEquals(1_020, state.get("mono").getAsLong());
        assertEquals("core-1", state.get("core").getAsString());

        JsonObject opened = lines.get(0);
        assertEquals(1, opened.get("format").getAsInt());
        assertEquals(3, opened.get("heartbeatEvery").getAsInt());
        assertEquals(16, opened.get("queueCapacity").getAsInt());

        JsonObject closed = lines.get(2);
        assertEquals(3, closed.get("seq").getAsLong());
        assertEquals(3, closed.get("events").getAsLong());
        assertEquals(0, closed.get("dropped").getAsLong());
    }

    @Test
    void valuesThatJsonCannotHoldBecomeNull() {

        StringWriter out = new StringWriter();
        JsonlEventSink sink = new JsonlEventSink(out, 16, 0, CLOCK, System::nanoTime, "c");

        sink.emit("placement.decision", EventLog.fields(
                "task", "task-001", "chosen", null, "cost", Double.NaN,
                "candidates", List.of(Map.of("total", Double.POSITIVE_INFINITY))));
        sink.close();

        JsonObject decision = lines(out.toString()).get(1);
        assertTrue(decision.get("chosen").isJsonNull());
        assertTrue(decision.get("cost").isJsonNull());
        assertTrue(decision.getAsJsonArray("candidates").get(0).getAsJsonObject()
                .get("total").isJsonNull());
    }

    @Test
    void aFullQueueDropsAndCountsEventsWithoutBlockingTheCaller() throws Exception {

        CountDownLatch writerStuck = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        StringWriter out = new StringWriter();

        Writer slowDisk = new Writer() {
            @Override
            public void write(char[] buffer, int offset, int length) throws IOException {
                writerStuck.countDown();
                try {
                    release.await();
                } catch (InterruptedException exception) {
                    throw new IOException(exception);
                }
                out.write(buffer, offset, length);
            }

            @Override
            public void flush() {
                // nothing buffered
            }

            @Override
            public void close() {
                // nothing to close
            }
        };

        int capacity = 4;
        JsonlEventSink sink = new JsonlEventSink(slowDisk, capacity, 0, CLOCK, System::nanoTime, "c");

        // The writer takes log.opened and blocks on the disk; the queue is now empty.
        assertTrue(writerStuck.await(5, TimeUnit.SECONDS));

        int emitted = 100;
        long start = System.nanoTime();

        for (int i = 0; i < emitted; i++) {
            sink.emit("node.heartbeat", EventLog.fields("node", "n1", "n", i + 1));
        }

        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 1_000,
                "emitting must not wait for the disk");

        release.countDown();
        sink.close();

        List<JsonObject> lines = lines(out.toString());
        List<JsonObject> dropped = lines.stream()
                .filter(line -> line.get("type").getAsString().equals("log.dropped"))
                .toList();
        long heartbeats = lines.stream()
                .filter(line -> line.get("type").getAsString().equals("node.heartbeat"))
                .count();

        assertEquals(capacity, heartbeats);
        assertEquals(1, dropped.size());
        assertEquals(emitted - capacity, dropped.get(0).get("count").getAsLong());

        JsonObject closed = lines.get(lines.size() - 1);
        assertEquals("log.closed", closed.get("type").getAsString());
        assertEquals(emitted - capacity, closed.get("dropped").getAsLong());

        // Dropped events took sequence numbers: written seqs have exactly that many gaps.
        long highest = closed.get("seq").getAsLong();
        assertEquals(highest - lines.size(), emitted - capacity);
    }

    @Test
    void closeIsIdempotentAndLaterEventsAreDiscarded() {

        StringWriter out = new StringWriter();
        JsonlEventSink sink = new JsonlEventSink(out, 16, 0, CLOCK, System::nanoTime, "c");

        sink.close();
        sink.emit("task.submitted", EventLog.fields("task", "task-001"));
        sink.close();

        assertFalse(sink.enabled());
        assertEquals(List.of("log.opened", "log.closed"),
                lines(out.toString()).stream().map(line -> line.get("type").getAsString()).toList());
    }

    @Test
    void aFileIsAppendedToAndEachRunHasItsOwnCoreId() throws IOException {

        Path file = dir.resolve("runs/2027-01-15/events.jsonl");
        EventLogConfig config = EventLogConfig.from(Map.of(EventLogConfig.FILE, file.toString())::get);

        JsonlEventSink first = JsonlEventSink.open(config, file, CLOCK);
        first.emit("task.submitted", EventLog.fields("task", "task-001"));
        first.close();

        JsonlEventSink second = JsonlEventSink.open(config, file, CLOCK);
        second.emit("task.submitted", EventLog.fields("task", "task-001"));
        second.close();

        List<JsonObject> lines = lines(file);

        assertEquals(6, lines.size());
        assertEquals(first.coreId(), lines.get(0).get("core").getAsString());
        assertEquals(second.coreId(), lines.get(5).get("core").getAsString());
        assertNotEquals(first.coreId(), second.coreId());
    }
}
