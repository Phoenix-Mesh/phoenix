// SPDX-License-Identifier: Apache-2.0

package com.phoenix.core;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.phoenix.events.EventLog;
import com.phoenix.model.NodeInfo;
import com.phoenix.model.NodeRecord;
import com.phoenix.model.NodeRegistrationRequest;
import com.phoenix.model.ResourceStatus;

/**
 * Transport-neutral entry point into the Phoenix domain model for node
 * registration and telemetry.
 *
 * <p>Transport gateways such as HTTP or MQTT decode their own wire formats
 * and translate them into these transport-neutral operations.
 *
 * <p>This service writes telemetry to the authoritative {@link DeviceRegistry}
 * and delegates lifecycle decisions to {@link NodeHealthMonitor}. It does
 * not contain transport-specific logic or lifecycle policy itself.
 *
 * <p>Every {@link EventLog#heartbeatEvery()}-th heartbeat of each node is
 * recorded as a {@code node.heartbeat} event with the reported resources.
 */
@Singleton
public class NodeTelemetryService {

    private final DeviceRegistry deviceRegistry;
    private final NodeHealthMonitor nodeHealthMonitor;
    private final EventLog events;

    /** Heartbeats received per node since it was first seen by this Core. */
    private final Map<String, AtomicLong> heartbeats = new ConcurrentHashMap<>();

    public NodeTelemetryService(
            DeviceRegistry deviceRegistry,
            NodeHealthMonitor nodeHealthMonitor) {

        this(deviceRegistry, nodeHealthMonitor, EventLog.NONE);
    }

    @Inject
    public NodeTelemetryService(
            DeviceRegistry deviceRegistry,
            NodeHealthMonitor nodeHealthMonitor,
            EventLog events) {

        this.deviceRegistry = deviceRegistry;
        this.nodeHealthMonitor = nodeHealthMonitor;
        this.events = Objects.requireNonNull(events, "events");
    }

    /**
     * Register a new node using transport-neutral registration data.
     */
    public NodeInfo register(NodeRegistrationRequest request) {
        return deviceRegistry.register(request);
    }

    /**
     * Record a heartbeat and resource snapshot for an already-registered
     * node.
     *
     * <p>The registry receives the telemetry and refreshes the authoritative
     * heartbeat timestamp. Lifecycle recovery is then delegated to the
     * health monitor.
     */
    public void reportHeartbeat(
            String nodeId,
            ResourceStatus status) {

        deviceRegistry.updateStatus(
                nodeId,
                status
        );

        nodeHealthMonitor.onHeartbeat(nodeId);

        sample(nodeId, status);
    }

    private void sample(String nodeId, ResourceStatus status) {

        int every = events.heartbeatEvery();

        if (every <= 0 || !events.enabled()) {
            return;
        }

        long n = heartbeats
                .computeIfAbsent(nodeId, ignored -> new AtomicLong())
                .incrementAndGet();

        if (n % every != 0) {
            return;
        }

        events.emit("node.heartbeat", EventLog.fields(
                "node", nodeId,
                "n", n,
                "cpuPercent", status.cpuUsagePercent(),
                "availableRamMb", status.availableRamMb(),
                "activeTasks", status.activeTasks(),
                "queueLength", status.queueLength(),
                "networkLatencyMs", status.networkLatencyMs(),
                "energyCostEstimate", status.energyCostEstimate()));
    }

    /**
     * Transport-neutral read access to a node's authoritative record.
     */
    public Optional<NodeRecord> get(String nodeId) {
        return deviceRegistry.get(nodeId);
    }
}
