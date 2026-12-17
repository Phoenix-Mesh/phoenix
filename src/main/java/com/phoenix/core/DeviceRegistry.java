// SPDX-License-Identifier: Apache-2.0

package com.phoenix.core;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.phoenix.events.EventLog;
import com.phoenix.model.NodeInfo;
import com.phoenix.model.NodeRecord;
import com.phoenix.model.NodeRegistrationRequest;
import com.phoenix.model.NodeStatus;
import com.phoenix.model.ResourceStatus;

/**
 * In-memory record of every node that has registered with Core.
 *
 * <p>Holds a {@link NodeRecord} per node, combining static identity with the
 * latest telemetry and lifecycle state, because placement needs both. The
 * backing map is an implementation detail; a persistent store can replace it
 * without changing this class's surface.
 *
 * <p>The registry stores state but owns no policy: lifecycle transitions are
 * decided by {@link NodeHealthMonitor}.
 *
 * <p>Records {@code node.registered} and every {@code node.state} change in
 * the {@link EventLog}.
 */
@Singleton
public class DeviceRegistry {

    private final Map<String, NodeRecord> nodes = new ConcurrentHashMap<>();
    private final EventLog events;

    public DeviceRegistry() {
        this(EventLog.NONE);
    }

    @Inject
    public DeviceRegistry(EventLog events) {
        this.events = Objects.requireNonNull(events, "events");
    }

    /**
     * Handles the self-registration protocol described in the design
     * discussion: a brand-new request gets a freshly minted stable
     * {@code nodeId}; a request carrying an {@code existingNodeId} (a
     * reconnect) keeps that identity and simply refreshes its record.
     *
     * @return the NodeInfo actually stored, with its resolved nodeId — read
     *         this back if you need to know the assigned id for a new node.
     */
    public NodeInfo register(NodeRegistrationRequest request) {
        String nodeId = request.isReconnect() ? request.existingNodeId() : UUID.randomUUID().toString();

        NodeInfo info = new NodeInfo(
                nodeId,
                request.displayName(),
                request.hardwareClass(),
                request.architecture(),
                request.cpuCores(),
                request.memoryMb(),
                request.adapterType(),
                request.capabilities());

        NodeRecord record = NodeRecord.newlyRegistered(info, request.initialStatus());
        NodeRecord previous = nodes.put(nodeId, record);
        registered(info, request.isReconnect(), previous);

        System.out.printf(
                "[Registry] Node registered: id=%s name=%s class=%s adapter=%s%n",
                nodeId, info.displayName(), info.hardwareClass(), info.adapterType());

        return info;
    }

    /** Lower-level register, used when NodeInfo/ResourceStatus are already assembled. */
    public void register(NodeInfo info, ResourceStatus initialStatus) {
        NodeRecord previous =
                nodes.put(info.nodeId(), NodeRecord.newlyRegistered(info, initialStatus));
        registered(info, previous != null, previous);
        System.out.printf(
                "[Registry] Node registered: id=%s name=%s class=%s adapter=%s%n",
                info.nodeId(), info.displayName(), info.hardwareClass(), info.adapterType());
    }

    private void registered(NodeInfo info, boolean reconnect, NodeRecord previous) {
        events.emit("node.registered", EventLog.fields(
                "node", info.nodeId(),
                "name", info.displayName(),
                "hardwareClass", String.valueOf(info.hardwareClass()),
                "adapter", info.adapterType(),
                "architecture", info.architecture(),
                "cpuCores", info.cpuCores(),
                "memoryMb", info.memoryMb(),
                "capabilities", info.capabilities() == null
                        ? List.of()
                        : info.capabilities().stream().sorted().toList(),
                "reconnect", reconnect,
                "previousState", previous == null ? null : previous.state().name()));
    }

    public void remove(String nodeId) {
        NodeRecord removed = nodes.remove(nodeId);
        if (removed != null) {
            System.out.println("[Registry] Node removed: " + nodeId);
        }
    }

    public Optional<NodeRecord> get(String nodeId) {
        return Optional.ofNullable(nodes.get(nodeId));
    }

    public List<NodeRecord> list() {
        return List.copyOf(nodes.values());
    }

    /** Nodes that may receive new work; see {@link NodeRecord#isSchedulable()}. */
    public List<NodeRecord> listSchedulable() {
        return nodes.values().stream()
                .filter(NodeRecord::isSchedulable)
                .toList();
    }

    /** Refresh a node's live resource snapshot (e.g. after a heartbeat/report). */
    public void updateStatus(String nodeId, ResourceStatus newStatus) {
        nodes.computeIfPresent(nodeId, (id, record) -> record.withStatus(newStatus).withHeartbeatNow());
    }

    /**
     * Record that a heartbeat was received without applying lifecycle policy.
     *
     * <p>The heartbeat timestamp is authoritative liveness data. Whether the
     * node should transition to ONLINE, DEGRADED, or OFFLINE is decided by
     * {@link NodeHealthMonitor}, not by the registry itself.
     */
    public void updateHeartbeat(String nodeId) {
        nodes.computeIfPresent(nodeId,(id, record) -> record.withHeartbeatNow());
    }

    /** Apply an ONLINE lifecycle transition requested by the health policy. */
    public void markOnline(String nodeId) {
        markOnline(nodeId, NodeStateCause.unspecified());
    }

    public void markDegraded(String nodeId) {
        markDegraded(nodeId, NodeStateCause.unspecified());
    }

    public void markOffline(String nodeId) {
        markOffline(nodeId, NodeStateCause.unspecified());
    }

    /** As {@link #markOnline(String)}, recording why in the event log. */
    public void markOnline(String nodeId, NodeStateCause cause) {
        transitionState(nodeId, NodeStatus.ONLINE, cause);
    }

    /** As {@link #markDegraded(String)}, recording why in the event log. */
    public void markDegraded(String nodeId, NodeStateCause cause) {
        transitionState(nodeId, NodeStatus.DEGRADED, cause);
    }

    /** As {@link #markOffline(String)}, recording why in the event log. */
    public void markOffline(String nodeId, NodeStateCause cause) {
        transitionState(nodeId, NodeStatus.OFFLINE, cause);
    }

    private void transitionState(String nodeId, NodeStatus newState, NodeStateCause cause) {

        NodeStatus[] before = new NodeStatus[1];

        nodes.computeIfPresent(nodeId, (id, record) -> {
            System.out.printf("[Registry] Node %s -> %s%n", id, newState);
            before[0] = record.state();
            return record.withState(newState);
        });

        if (before[0] != null && before[0] != newState) {
            Map<String, Object> fields = EventLog.fields(
                    "node", nodeId,
                    "from", before[0].name(),
                    "to", newState.name(),
                    "cause", cause.name());
            fields.putAll(cause.detail());
            events.emit("node.state", fields);
        }
    }

    public int size() {
        return nodes.size();
    }
}
