// SPDX-License-Identifier: Apache-2.0

package com.phoenix.core;

import java.util.Map;
import java.util.Objects;

import com.phoenix.events.EventLog;

/**
 * Why a node changed state, as recorded in a {@code node.state} event.
 *
 * @param name   the {@code cause} field
 * @param detail further fields of the event, specific to the cause
 */
public record NodeStateCause(String name, Map<String, Object> detail) {

    public NodeStateCause {
        Objects.requireNonNull(name, "name");
        detail = Map.copyOf(detail);
    }

    /** A heartbeat arrived from a node that was not ONLINE. */
    public static NodeStateCause heartbeatResumed() {
        return new NodeStateCause("heartbeat-resumed", Map.of());
    }

    /** No heartbeat for {@code silentMs}; the health monitor's thresholds. */
    public static NodeStateCause heartbeatStale(long silentMs) {
        return new NodeStateCause("heartbeat-stale", EventLog.fields("silentMs", silentMs));
    }

    /** An attempt on the node failed in a way that implicates the node. */
    public static NodeStateCause taskFailure(String taskId, String reason) {
        return new NodeStateCause("task-failure", EventLog.fields(
                "task", Objects.requireNonNull(taskId, "taskId"),
                "reason", Objects.requireNonNull(reason, "reason")));
    }

    /** A caller that does not say why. */
    public static NodeStateCause unspecified() {
        return new NodeStateCause("unspecified", Map.of());
    }
}
