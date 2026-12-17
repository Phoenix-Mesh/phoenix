// SPDX-License-Identifier: Apache-2.0

package com.phoenix;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.StringWriter;
import java.time.Clock;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.Test;

import com.phoenix.core.DeviceRegistry;
import com.phoenix.core.NodeHealthMonitor;
import com.phoenix.dispatch.PendingTaskQueue;
import com.phoenix.dispatch.TaskAdmission;
import com.phoenix.events.EventLog;
import com.phoenix.events.TestSinks;
import com.phoenix.model.TaskDescriptor;
import com.phoenix.tui.TaskJournal;

class CoreShutdownTest {

    @Test
    void stopsAdmissionHealthGatewaysThenClosesTheEventLog() {

        List<String> stopped = new CopyOnWriteArrayList<>();

        CoreShutdown shutdown = new CoreShutdown(
                () -> stopped.add("admission"),
                () -> stopped.add("health"),
                () -> stopped.add("mqtt"),
                () -> stopped.add("http"),
                () -> stopped.add("events"));

        assertTrue(shutdown.run("test"));

        assertEquals(List.of("admission", "health", "mqtt", "http", "events"), stopped);
        assertEquals(List.of("task admission", "health monitor", "MQTT gateway", "HTTP server",
                        "event log"),
                shutdown.steps().stream().map(CoreShutdown.Step::name).toList());
    }

    @Test
    void runsOnceWhicheverPathGetsThereFirst() {

        List<String> stopped = new CopyOnWriteArrayList<>();
        Runnable step = () -> stopped.add("step");

        CoreShutdown shutdown = new CoreShutdown(step, step, step, step, step);

        assertTrue(shutdown.run("console closed"));
        assertFalse(shutdown.run("JVM shutdown"));

        assertEquals(5, stopped.size());
    }

    @Test
    void aFailingStepDoesNotKeepTheRestFromRunning() {

        List<String> stopped = new CopyOnWriteArrayList<>();

        CoreShutdown shutdown = new CoreShutdown(
                () -> stopped.add("admission"),
                () -> {
                    throw new IllegalStateException("health monitor is stuck");
                },
                () -> stopped.add("mqtt"),
                () -> stopped.add("http"),
                () -> stopped.add("events"));

        shutdown.run("test");

        assertEquals(List.of("admission", "mqtt", "http", "events"), stopped);
    }

    @Test
    void theEventLogIsClosedAfterTheServicesThatWriteToIt() {

        StringWriter out = new StringWriter();
        EventLog events = TestSinks.sink(out, 64, Clock.systemUTC());
        DeviceRegistry registry = new DeviceRegistry(events);
        NodeHealthMonitor monitor = new NodeHealthMonitor(registry);
        TaskAdmission admission = new TaskAdmission(new PendingTaskQueue(), null,
                new TaskJournal(), events);

        monitor.start();
        admission.start();

        // A task submitted while admission still runs is recorded...
        admission.submitFresh(new TaskDescriptor("task-001", "Monte-Carlo-Pi", 1, 128));

        new CoreShutdown(admission::stop, monitor::stop, () -> { }, () -> { }, events::close)
                .run("test");

        // ...and one submitted after shutdown is refused and not recorded.
        assertTrue(admission.submitFresh(new TaskDescriptor("task-002", "Monte-Carlo-Pi", 1, 128))
                .isCompletedExceptionally());

        List<String> types = out.toString().lines()
                .map(line -> line.replaceAll(".*\"type\":\"([^\"]+)\".*", "$1"))
                .toList();

        assertEquals(List.of("log.opened", "task.submitted", "log.closed"), types);
    }
}
