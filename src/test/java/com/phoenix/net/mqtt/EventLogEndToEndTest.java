// SPDX-License-Identifier: Apache-2.0

package com.phoenix.net.mqtt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.phoenix.adapter.impl.AndroidAdapter;
import com.phoenix.adapter.impl.Esp32Adapter;
import com.phoenix.adapter.impl.LinuxAdapter;
import com.phoenix.core.AdapterRegistry;
import com.phoenix.core.DeviceRegistry;
import com.phoenix.core.NodeAttachments;
import com.phoenix.core.NodeHealthMonitor;
import com.phoenix.core.NodeTelemetryService;
import com.phoenix.core.PlacementReservationService;
import com.phoenix.core.TaskLifecycleService;
import com.phoenix.core.TaskTimeoutPolicy;
import com.phoenix.dispatch.PendingTaskQueue;
import com.phoenix.dispatch.TaskAdmission;
import com.phoenix.dispatch.TaskDispatcher;
import com.phoenix.events.EventLogConfig;
import com.phoenix.events.JsonlEventSink;
import com.phoenix.model.TaskDescriptor;
import com.phoenix.net.NodeAgentClient;
import com.phoenix.net.NodeTransportRouter;
import com.phoenix.recovery.TaskRecoveryManager;
import com.phoenix.scheduler.GreedyCostScheduler;
import com.phoenix.scheduler.WeightedPlacementCostModel;
import com.phoenix.tui.TaskJournal;

/**
 * A task submitted to a Core wired with a JSON Lines event log and run by a
 * fake MQTT agent leaves exactly the documented event sequence, from which
 * every per-phase timing can be computed.
 */
class EventLogEndToEndTest {

    @TempDir
    Path dir;

    private TaskAdmission admission;
    private MqttNodeGateway gateway;
    private JsonlEventSink events;

    @AfterEach
    void stop() {
        if (admission != null) {
            admission.stop();
        }
        if (gateway != null) {
            gateway.stop();
        }
        if (events != null) {
            events.close();
        }
    }

    @Test
    void aTaskOverMqttLeavesTheExactEventSequenceAndItsPhaseTimings() throws Exception {

        Path file = dir.resolve("events.jsonl");
        events = JsonlEventSink.open(
                EventLogConfig.from(Map.of(EventLogConfig.FILE, file.toString())::get),
                file,
                Clock.systemUTC());

        // Core, as PhoenixModule wires it, on the in-memory broker.
        InMemoryMqttBroker broker = new InMemoryMqttBroker();
        DeviceRegistry registry = new DeviceRegistry(events);
        NodeTelemetryService telemetry = new NodeTelemetryService(
                registry, new NodeHealthMonitor(registry), events);
        TaskLifecycleService lifecycle = new TaskLifecycleService(events);
        NodeAttachments attachments = new NodeAttachments();
        MqttSessions sessions = new MqttSessions();
        MqttAttempts attempts = new MqttAttempts(lifecycle);

        Map<String, String> environment = new HashMap<>();
        environment.put("PHOENIX_MQTT_ENROLLMENT_TOKEN", MqttFixture.ENROLLMENT_TOKEN);
        MqttConfig config = MqttConfig.from(
                Map.of("phoenix.mqtt.url", "tcp://127.0.0.1:1883")::get, environment::get);

        MqttBrokerLink link = new MqttBrokerLink(config, cfg -> broker.connect(cfg.clientId()));
        gateway = new MqttNodeGateway(link, telemetry, attachments, sessions, attempts);
        MqttNodeAgentClient client = new MqttNodeAgentClient(
                link, attachments, sessions, attempts, lifecycle,
                new TaskTimeoutPolicy(Duration.ofSeconds(2), Duration.ofSeconds(2),
                        Duration.ofSeconds(1)));
        gateway.start();

        Map<String, NodeAgentClient> mqtt = Map.of(MqttNodeGateway.TRANSPORT_ID, client);
        NodeAgentClient noHttp = (target, task) -> {
            throw new AssertionError("an MQTT node was sent over HTTP");
        };
        AdapterRegistry adapters = new AdapterRegistry(Map.of(
                "android", new AndroidAdapter(new NodeTransportRouter(attachments, mqtt, noHttp)),
                "linux", new LinuxAdapter(new NodeTransportRouter(attachments, mqtt, noHttp)),
                "esp32", new Esp32Adapter(
                        new NodeTransportRouter(attachments, mqtt, Esp32Adapter::noTransport))));

        PendingTaskQueue pending = new PendingTaskQueue();
        TaskJournal journal = new TaskJournal();
        PlacementReservationService reservations = new PlacementReservationService(
                registry, new GreedyCostScheduler(new WeightedPlacementCostModel(), events));
        TaskDispatcher dispatcher = new TaskDispatcher(
                registry, adapters, journal, new TaskRecoveryManager(), pending, reservations,
                lifecycle, events);
        admission = new TaskAdmission(pending, dispatcher, journal, events);
        admission.start();

        FakeMqttAgent phone = new FakeMqttAgent(broker, link.topics(), "android-a1");
        phone.register(MqttFixture.ENROLLMENT_TOKEN);
        phone.heartbeat();

        TaskDispatcher.Outcome outcome = admission
                .submitFresh(new TaskDescriptor("task-001", "Monte-Carlo-Pi", 1, 128))
                .get(10, TimeUnit.SECONDS);

        assertInstanceOf(TaskDispatcher.Outcome.Completed.class, outcome);

        admission.stop();
        gateway.stop();
        events.close();

        List<JsonObject> lines = Files.readAllLines(file, StandardCharsets.UTF_8).stream()
                .map(line -> JsonParser.parseString(line).getAsJsonObject())
                .toList();

        // The exact sequence.
        assertEquals(List.of(
                        "log.opened",
                        "node.registered",
                        "task.submitted",
                        "placement.decision",
                        "attempt.dispatched",
                        "attempt.acked",
                        "attempt.started",
                        "attempt.finished",
                        "task.finished",
                        "log.closed"),
                lines.stream().map(line -> line.get("type").getAsString()).toList());

        // One Core run, numbered without gaps.
        for (int i = 0; i < lines.size(); i++) {
            assertEquals(i + 1, lines.get(i).get("seq").getAsLong());
            assertEquals(events.coreId(), lines.get(i).get("core").getAsString());
        }

        Map<String, JsonObject> byType = new HashMap<>();
        lines.forEach(line -> byType.put(line.get("type").getAsString(), line));

        assertEquals(phone.nodeId, byType.get("node.registered").get("node").getAsString());
        assertEquals(phone.nodeId, byType.get("placement.decision").get("chosen").getAsString());
        assertEquals("COMPLETED", byType.get("attempt.finished").get("outcome").getAsString());
        assertEquals("NONE", byType.get("attempt.finished").get("reason").getAsString());
        assertEquals("SUCCESS", byType.get("task.finished").get("status").getAsString());

        String attemptId = byType.get("attempt.dispatched").get("attemptId").getAsString();
        for (String type : List.of("attempt.acked", "attempt.started", "attempt.finished")) {
            assertEquals(attemptId, byType.get(type).get("attemptId").getAsString(), type);
            assertEquals(phone.nodeId, byType.get(type).get("node").getAsString(), type);
            assertEquals("task-001", byType.get(type).get("task").getAsString(), type);
        }

        // Per-phase timings, from the monotonic clock.
        long submitted = mono(byType, "task.submitted");
        long dispatched = mono(byType, "attempt.dispatched");
        long acked = mono(byType, "attempt.acked");
        long started = mono(byType, "attempt.started");
        long attemptDone = mono(byType, "attempt.finished");
        long finished = mono(byType, "task.finished");

        long queue = dispatched - submitted;
        long delivery = acked - dispatched;
        long execution = attemptDone - started;
        long endToEnd = finished - submitted;

        assertTrue(queue >= 0 && delivery >= 0 && execution >= 0, "phases are non-negative");
        assertTrue(started >= acked, "a task starts after it is delivered");
        assertTrue(endToEnd >= queue + delivery + execution, "the phases fit in end-to-end");
        assertTrue(byType.get("placement.decision").get("decisionNs").getAsLong() <= queue,
                "the decision is part of the queue time");
    }

    private static long mono(Map<String, JsonObject> byType, String type) {
        return byType.get(type).get("mono").getAsLong();
    }
}
