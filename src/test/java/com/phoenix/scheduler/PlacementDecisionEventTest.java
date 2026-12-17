// SPDX-License-Identifier: Apache-2.0

package com.phoenix.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.phoenix.model.HardwareClass;
import com.phoenix.model.NodeInfo;
import com.phoenix.model.NodeRecord;
import com.phoenix.model.ResourceStatus;
import com.phoenix.model.TaskDescriptor;
import com.phoenix.testsupport.RecordingEventLog;

/** Every placement call is recorded with each candidate's checks and cost terms. */
class PlacementDecisionEventTest {

    private final RecordingEventLog events = new RecordingEventLog();
    private final GreedyCostScheduler scheduler =
            new GreedyCostScheduler(new WeightedPlacementCostModel(), events);

    private static NodeRecord node(String id, int cores, long freeMb, double latencyMs) {
        return NodeRecord.newlyRegistered(
                new NodeInfo(id, "Node-" + id, HardwareClass.LINUX, "x86_64", cores, 16_384,
                        "linux", Set.of()),
                ResourceStatus.of(10.0, freeMb, 0, 0, latencyMs, 4.5));
    }

    @Test
    void recordsEveryCandidateTheChoiceAndTheDecisionTime() {

        NodeRecord tooSmall = node("small", 1, 100, 5);
        NodeRecord near = node("near", 4, 8_000, 5);
        NodeRecord far = node("far", 4, 8_000, 80);

        Optional<NodeRecord> chosen = scheduler.selectNode(
                new TaskDescriptor("task-001", "Monte-Carlo-Pi", 2, 512),
                List.of(tooSmall, near, far));

        assertEquals("near", chosen.orElseThrow().nodeId());
        assertEquals(List.of("placement.decision"), events.types());

        Map<String, ?> decision = events.all().get(0).fields();
        assertEquals("task-001", decision.get("task"));
        assertEquals(GreedyCostScheduler.POLICY, decision.get("policy"));
        assertEquals("near", decision.get("chosen"));
        assertTrue((Long) decision.get("decisionNs") >= 0);

        List<?> candidates = (List<?>) decision.get("candidates");
        assertEquals(3, candidates.size());

        Map<?, ?> small = (Map<?, ?>) candidates.get(0);
        assertEquals("small", small.get("node"));
        assertEquals(false, small.get("eligible"));
        assertEquals(List.of("cpu", "memory"), small.get("failed"));
        assertNull(small.get("cost"));

        Map<?, ?> nearCost = (Map<?, ?>) ((Map<?, ?>) candidates.get(1)).get("cost");
        Map<?, ?> farCost = (Map<?, ?>) ((Map<?, ?>) candidates.get(2)).get("cost");
        assertEquals(5.0, nearCost.get("latency"));
        assertEquals(80.0, farCost.get("latency"));
        assertEquals(nearCost.get("total"), decision.get("cost"));
        assertTrue((Double) nearCost.get("total") < (Double) farCost.get("total"));
    }

    @Test
    void aDecisionWithNoEligibleNodeIsRecordedToo() {

        Optional<NodeRecord> chosen = scheduler.selectNode(
                new TaskDescriptor("task-002", "Monte-Carlo-Pi", 8, 512),
                List.of(node("n1", 4, 8_000, 5)));

        assertTrue(chosen.isEmpty());

        Map<String, ?> decision = events.all().get(0).fields();
        assertNull(decision.get("chosen"));
        assertNull(decision.get("cost"));
        assertEquals(List.of("cpu"),
                ((Map<?, ?>) ((List<?>) decision.get("candidates")).get(0)).get("failed"));
    }
}
