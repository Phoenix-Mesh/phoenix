// SPDX-License-Identifier: Apache-2.0

package com.phoenix.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.StringWriter;
import java.io.Writer;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.phoenix.events.EventLog;
import com.phoenix.events.TestSinks;
import com.phoenix.model.HardwareClass;
import com.phoenix.model.NodeInfo;
import com.phoenix.model.ResourceStatus;
import com.phoenix.model.TaskLifecycleState;
import com.phoenix.model.TaskResult;
import com.phoenix.testsupport.MutableClock;
import com.phoenix.testsupport.RecordingEventLog;

/** The events recorded by the registry, telemetry and the lifecycle ledger. */
class CoreEventsTest {

    private static NodeInfo info(String id) {
        return new NodeInfo(id, "Laptop-" + id, HardwareClass.LINUX, "x86_64", 4, 8_192,
                "linux", Set.of("python", "cpu"));
    }

    private static ResourceStatus status() {
        return ResourceStatus.of(12.5, 6_000, 1, 0, 4.0, 4.5);
    }

    @Test
    void registrationAndEveryRealStateChangeAreRecordedWithTheirCause() {

        RecordingEventLog events = new RecordingEventLog();
        DeviceRegistry registry = new DeviceRegistry(events);

        registry.register(info("n1"), status());
        registry.markDegraded("n1", NodeStateCause.taskFailure("task-007", "EXECUTION_TIMEOUT"));
        registry.markDegraded("n1", NodeStateCause.heartbeatStale(21_000)); // no change
        registry.markOffline("n1", NodeStateCause.heartbeatStale(61_000));
        registry.markOnline("n1"); // a caller that gives no cause

        assertEquals(List.of("node.registered", "node.state", "node.state", "node.state"),
                events.types());

        Map<String, ?> registered = events.all().get(0).fields();
        assertEquals("n1", registered.get("node"));
        assertEquals("LINUX", registered.get("hardwareClass"));
        assertEquals(List.of("cpu", "python"), registered.get("capabilities"));
        assertEquals(false, registered.get("reconnect"));

        assertEquals(Map.of("node", "n1", "from", "ONLINE", "to", "DEGRADED",
                        "cause", "task-failure", "task", "task-007", "reason", "EXECUTION_TIMEOUT"),
                events.all().get(1).fields());
        assertEquals(Map.of("node", "n1", "from", "DEGRADED", "to", "OFFLINE",
                        "cause", "heartbeat-stale", "silentMs", 61_000L),
                events.all().get(2).fields());
        assertEquals("unspecified", events.all().get(3).fields().get("cause"));
    }

    @Test
    void everyNthHeartbeatOfEachNodeIsSampled() {

        RecordingEventLog events = new RecordingEventLog(2);
        DeviceRegistry registry = new DeviceRegistry(events);
        NodeTelemetryService telemetry = new NodeTelemetryService(
                registry, new NodeHealthMonitor(registry), events);

        registry.register(info("n1"), status());
        registry.register(info("n2"), status());

        for (int i = 0; i < 5; i++) {
            telemetry.reportHeartbeat("n1", status());
        }
        telemetry.reportHeartbeat("n2", status());

        List<RecordingEventLog.Recorded> heartbeats = events.ofType("node.heartbeat");

        assertEquals(2, heartbeats.size());
        assertEquals(List.of(2L, 4L), heartbeats.stream().map(h -> h.fields().get("n")).toList());
        assertEquals("n1", heartbeats.get(0).fields().get("node"));
        assertEquals(12.5, heartbeats.get(0).fields().get("cpuPercent"));
        assertEquals(6_000L, heartbeats.get(0).fields().get("availableRamMb"));
    }

    @Test
    void noHeartbeatIsSampledByDefault() {

        RecordingEventLog events = new RecordingEventLog();
        DeviceRegistry registry = new DeviceRegistry(events);
        NodeTelemetryService telemetry = new NodeTelemetryService(
                registry, new NodeHealthMonitor(registry), events);

        registry.register(info("n1"), status());
        telemetry.reportHeartbeat("n1", status());

        assertTrue(events.ofType("node.heartbeat").isEmpty());
    }

    @Test
    void attemptPhasesAreRecordedOnceEachAndAnImplicitDeliveryStillCounts() {

        RecordingEventLog events = new RecordingEventLog();
        AtomicInteger ids = new AtomicInteger();
        TaskLifecycleService lifecycle = new TaskLifecycleService(
                new MutableClock(), () -> "attempt-" + ids.incrementAndGet(), events);

        TaskLifecycleService.Attempt first =
                lifecycle.accepted("task-001", "n1", AttemptFencing.ENFORCED);
        lifecycle.delivered(first);
        lifecycle.delivered(first); // duplicate ack
        lifecycle.started(first);
        lifecycle.reported(first, new TaskResult("task-001", "SUCCESS", "ok"));

        // A node that reports its start before its ack: delivery is implied.
        TaskLifecycleService.Attempt second =
                lifecycle.accepted("task-002", "n2", AttemptFencing.ENFORCED);
        lifecycle.started(second);
        lifecycle.delivered(second);

        assertEquals(List.of(
                "attempt.dispatched", "attempt.acked", "attempt.started",
                "attempt.dispatched", "attempt.acked", "attempt.started"), events.types());

        assertEquals(Map.of("task", "task-001", "attempt", 1, "attemptId", "attempt-1",
                        "node", "n1", "fencing", "ENFORCED"),
                events.all().get(0).fields());
        assertEquals(Map.of("task", "task-002", "attempt", 1, "attemptId", "attempt-2",
                        "node", "n2"),
                events.all().get(4).fields());
    }

    @Test
    void aFullEventLogDropsAndCountsEventsWhileTheLifecycleCarriesOn() throws Exception {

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

        // Capacity 1: with the writer stuck on log.opened, one event waits, the rest drop.
        EventLog events = TestSinks.sink(slowDisk, 1, Clock.systemUTC());
        assertTrue(writerStuck.await(5, TimeUnit.SECONDS));

        TaskLifecycleService lifecycle = new TaskLifecycleService(
                Clock.systemUTC(), () -> UUID.randomUUID().toString(), events);

        int tasks = 1_000;
        long start = System.nanoTime();

        for (int i = 0; i < tasks; i++) {
            String task = "task-" + i;
            TaskLifecycleService.Attempt attempt =
                    lifecycle.accepted(task, "n1", AttemptFencing.ENFORCED);
            lifecycle.delivered(attempt);
            lifecycle.started(attempt);
            lifecycle.reported(attempt, new TaskResult(task, "SUCCESS", "ok"));
        }

        assertTrue(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start) < 5,
                "lifecycle reports must not wait for the event log");

        for (int i = 0; i < tasks; i++) {
            assertEquals(TaskLifecycleState.COMPLETED,
                    lifecycle.snapshot("task-" + i).orElseThrow().state());
        }

        release.countDown();
        events.close();

        List<JsonObject> lines = out.toString().lines()
                .map(line -> JsonParser.parseString(line).getAsJsonObject())
                .toList();

        // dispatched, acked, started per task; the first one fitted in the queue.
        long expectedDrops = 3L * tasks - 1;

        assertEquals(List.of("log.opened", "log.dropped", "attempt.dispatched", "log.closed"),
                lines.stream().map(line -> line.get("type").getAsString()).toList());
        assertEquals(expectedDrops, lines.get(1).get("count").getAsLong());
        assertEquals(expectedDrops, lines.get(3).get("dropped").getAsLong());
    }
}
