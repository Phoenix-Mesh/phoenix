// SPDX-License-Identifier: Apache-2.0

package com.phoenix;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Stops Core's services in a fixed order, once, from whichever path gets
 * there first: the console quitting, or the JVM shutting down on
 * {@code SIGTERM} or {@code SIGINT}.
 *
 * <p>The order: stop admitting and running tasks, then stop health
 * monitoring (so no node is declared offline because the gateways went
 * quiet), then the MQTT gateway and the HTTP server, and last close the event
 * log, so it holds every event the other steps recorded. A step that fails is
 * reported and the next one still runs.
 */
final class CoreShutdown {

    /** One named step. */
    record Step(String name, Runnable action) {

        Step {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(action, "action");
        }
    }

    private final List<Step> steps;
    private final AtomicBoolean done = new AtomicBoolean();

    CoreShutdown(
            Runnable stopTaskAdmission,
            Runnable stopHealthMonitor,
            Runnable stopMqttGateway,
            Runnable stopHttpServer,
            Runnable closeEventLog) {

        this.steps = List.of(
                new Step("task admission", stopTaskAdmission),
                new Step("health monitor", stopHealthMonitor),
                new Step("MQTT gateway", stopMqttGateway),
                new Step("HTTP server", stopHttpServer),
                new Step("event log", closeEventLog));
    }

    List<Step> steps() {
        return steps;
    }

    /**
     * Runs every step in order. Only the first call does anything.
     *
     * @param why said in the log line that announces the shutdown
     * @return whether this call stopped Core
     */
    boolean run(String why) {

        if (!done.compareAndSet(false, true)) {
            return false;
        }

        System.out.println("[Core] Shutting down (" + why + ")...");

        for (Step step : steps) {
            try {
                step.action().run();
            } catch (RuntimeException exception) {
                System.err.println("[Core] Stopping " + step.name() + " failed: " + exception);
            }
        }

        System.out.println("[Core] Stopped.");
        System.out.flush();

        return true;
    }
}
