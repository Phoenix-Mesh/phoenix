// SPDX-License-Identifier: Apache-2.0

package com.phoenix.scheduler;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.StringJoiner;

import com.google.inject.Inject;
import com.phoenix.events.EventLog;
import com.phoenix.model.NodeRecord;
import com.phoenix.model.TaskDescriptor;
import com.phoenix.model.TaskRequirements;

/**
 * Greedy argmin implementation of Phoenix's weighted placement model.
 *
 * <p>Every call records a {@code placement.decision} event: each candidate
 * with the result of every hard-requirement check and, if eligible, its cost
 * terms; the chosen node; and how long the decision took, measured from
 * receiving the candidates to choosing, without any logging.
 */
public class GreedyCostScheduler implements TaskScheduler {

    /** The {@code policy} field of this scheduler's decisions. */
    public static final String POLICY = "greedy-cost";

    private final PlacementCostModel costModel;
    private final EventLog events;

    public GreedyCostScheduler(
            PlacementCostModel costModel) {

        this(costModel, EventLog.NONE);
    }

    @Inject
    public GreedyCostScheduler(
            PlacementCostModel costModel,
            EventLog events) {

        this.costModel = costModel;
        this.events = Objects.requireNonNull(events, "events");
    }

    @Override
    public Optional<NodeRecord> selectNode(
            TaskDescriptor task,
            List<NodeRecord> candidates) {

        long started = events.nanoTime();

        List<Evaluation> evaluations = new ArrayList<>(candidates.size());
        Evaluation best = null;

        for (NodeRecord node : candidates) {

            List<String> failed = failedChecks(node, task);

            if (!failed.isEmpty()) {
                evaluations.add(new Evaluation(node, failed, null));
                continue;
            }

            Evaluation evaluation =
                    new Evaluation(node, failed, costModel.breakdown(node, task));
            evaluations.add(evaluation);

            /*
             * Double.compare orders NaN above every number, so a node whose
             * cost cannot be computed is chosen only if no node has a real
             * cost. The first eligible candidate is always accepted with its
             * own cost, so an eligible node is always selected.
             */
            if (best == null
                    || Double.compare(evaluation.cost().total(), best.cost().total()) < 0) {
                best = evaluation;
            }
        }

        long decisionNs = events.nanoTime() - started;

        record(task, evaluations, best, decisionNs);

        if (best == null) {
            System.out.println(
                    "[Scheduler] No eligible nodes for task "
                            + task.id()
            );

            return Optional.empty();
        }

        StringJoiner summary = new StringJoiner(" | ");
        int eligible = 0;

        for (Evaluation evaluation : evaluations) {

            if (evaluation.cost() == null) {
                continue;
            }

            eligible++;
            PlacementCostModel.CostBreakdown breakdown = evaluation.cost();

            summary.add(
                    String.format(
                            "%s{C=%.3f,T=%.2f,E=%.2f,L=%.2f,R=%.2f}",
                            evaluation.node().info().displayName(),
                            breakdown.total(),
                            breakdown.executionTime(),
                            breakdown.energyCost(),
                            breakdown.loadPenalty(),
                            breakdown.networkLatency()
                    )
            );
        }

        System.out.printf(
                "[Placement] %s candidates=%d | %s | SELECTED=%s cost=%.3f%n",
                task.id(),
                eligible,
                summary,
                best.node().info().displayName(),
                best.cost().total()
        );

        return Optional.of(best.node());
    }

    private void record(
            TaskDescriptor task,
            List<Evaluation> evaluations,
            Evaluation best,
            long decisionNs) {

        if (!events.enabled()) {
            return;
        }

        List<Map<String, Object>> candidates = new ArrayList<>(evaluations.size());

        for (Evaluation evaluation : evaluations) {

            PlacementCostModel.CostBreakdown cost = evaluation.cost();

            candidates.add(EventLog.fields(
                    "node", evaluation.node().nodeId(),
                    "eligible", cost != null,
                    "failed", evaluation.failed(),
                    "cost", cost == null
                            ? null
                            : EventLog.fields(
                                    "executionTime", cost.executionTime(),
                                    "energy", cost.energyCost(),
                                    "load", cost.loadPenalty(),
                                    "latency", cost.networkLatency(),
                                    "total", cost.total())));
        }

        events.emit("placement.decision", EventLog.fields(
                "task", task.id(),
                "policy", POLICY,
                "candidates", candidates,
                "chosen", best == null ? null : best.node().nodeId(),
                "cost", best == null ? null : best.cost().total(),
                "decisionNs", decisionNs));
    }

    /**
     * A candidate node is eligible only when every hard constraint declared
     * by {@link TaskRequirements} passes: CPU, memory, hardware class,
     * required capabilities, and maximum network latency (issue #14 — these
     * were declared on the model but not all of them were previously
     * enforced here). The cost model only ever ranks nodes that pass all
     * five; it never compensates for a violated hard requirement.
     *
     * @return the names of the checks the node fails; empty if eligible
     */
    private static List<String> failedChecks(
            NodeRecord node,
            TaskDescriptor task) {

        TaskRequirements req = task.requirements();
        List<String> failed = new ArrayList<>(0);

        if (node.info().cpuCores() < req.cpuCores()) {
            failed.add("cpu");
        }

        if (node.status().availableRamMb() < req.memoryMb()) {
            failed.add("memory");
        }

        boolean hardwareOk =
                req.requiredHardwareClass()
                        .map(required ->
                                required == node.info().hardwareClass())
                        .orElse(true);

        if (!hardwareOk) {
            failed.add("hardwareClass");
        }

        if (!node.info().capabilities()
                .containsAll(req.requiredCapabilities())) {
            failed.add("capabilities");
        }

        boolean latencyOk =
                req.maxNetworkLatencyMs()
                        .map(maxLatencyMs ->
                                node.status().networkLatencyMs() <= maxLatencyMs)
                        .orElse(true);

        if (!latencyOk) {
            failed.add("latency");
        }

        return failed;
    }

    private record Evaluation(
            NodeRecord node,
            List<String> failed,
            PlacementCostModel.CostBreakdown cost
    ) {}
}
