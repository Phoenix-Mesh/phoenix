// SPDX-License-Identifier: Apache-2.0

package com.phoenix;

import java.time.Clock;
import java.util.concurrent.CountDownLatch;

import com.google.inject.Guice;
import com.google.inject.Injector;
import com.phoenix.core.InFlightAttemptReconciler;
import com.phoenix.core.NodeHealthMonitor;
import com.phoenix.core.PhoenixModule;
import com.phoenix.dispatch.TaskAdmission;
import com.phoenix.events.EventLog;
import com.phoenix.net.RegistrationServer;
import com.phoenix.net.mqtt.MqttNodeGateway;
import com.phoenix.tui.PhoenixTui;

/**
 * Phoenix Core entry point: wires the module, starts the node-agent gateway,
 * health monitoring and task admission, then runs the operator console or,
 * with {@code -Dphoenix.console=false}, runs headless until it is stopped.
 *
 * <p>The HTTP gateway listens on {@code phoenix.port} (default 8080). The
 * MQTT gateway connects to the broker in {@code phoenix.mqtt.url}, if set.
 *
 * <p>Headless, Core logs to standard output with a UTC timestamp on every
 * line and runs until {@code SIGTERM} or {@code SIGINT}. Either way, Core
 * stops through {@link CoreShutdown}, also when the JVM is shut down by a
 * signal while the console runs.
 */
public class App {

    private static final int DEFAULT_PORT = 8080;

    static final String CONSOLE = "phoenix.console";

    public static void main(String[] args)
            throws Exception {

        boolean console = consoleEnabled(System.getProperty(CONSOLE));

        if (!console) {
            Clock clock = Clock.systemUTC();
            System.setOut(TimestampedOutput.around(System.out, clock));
            System.setErr(TimestampedOutput.around(System.err, clock));
        }

        Injector injector =
                Guice.createInjector(
                        new PhoenixModule()
                );

        RegistrationServer server =
                injector.getInstance(
                        RegistrationServer.class
                );

        TaskAdmission taskAdmission =
                injector.getInstance(
                        TaskAdmission.class
                );

        NodeHealthMonitor nodeHealthMonitor =
                injector.getInstance(
                        NodeHealthMonitor.class
                );

        InFlightAttemptReconciler inFlightReconciler =
                injector.getInstance(
                        InFlightAttemptReconciler.class
                );

        // Resolved first so an invalid phoenix.mqtt.* setting stops Core
        // before anything starts.
        MqttNodeGateway mqttGateway =
                injector.getInstance(
                        MqttNodeGateway.class
                );

        EventLog eventLog =
                injector.getInstance(
                        EventLog.class
                );

        CoreShutdown shutdown =
                new CoreShutdown(
                        taskAdmission::stop,
                        nodeHealthMonitor::stop,
                        mqttGateway::stop,
                        server::stop,
                        eventLog::close
                );

        Runtime.getRuntime().addShutdownHook(
                new Thread(
                        () -> shutdown.run("JVM shutdown"),
                        "phoenix-shutdown")
        );

        // Subscribe before any node can be declared OFFLINE.
        inFlightReconciler.start();

        server.start(
                Integer.getInteger("phoenix.port", DEFAULT_PORT)
        );

        mqttGateway.start();

        nodeHealthMonitor.start();

        taskAdmission.start();

        System.out.println(
                "Phoenix Core initialized."
        );

        if (!console) {

            System.out.println(
                    "[Core] Running without the console; stop with SIGTERM or Ctrl-C."
            );

            // Shutdown hooks stop Core; this thread only keeps it alive.
            new CountDownLatch(1).await();

            return;
        }

        try {

            PhoenixTui tui =
                    injector.getInstance(
                            PhoenixTui.class
                    );

            tui.run();

        } finally {

            shutdown.run("console closed");
        }
    }

    /**
     * {@code phoenix.console}: unset or {@code true} runs the console,
     * {@code false} runs headless.
     *
     * @throws IllegalArgumentException for any other value
     */
    static boolean consoleEnabled(String value) {

        if (value == null || value.isBlank()
                || value.strip().equalsIgnoreCase("true")) {
            return true;
        }

        if (value.strip().equalsIgnoreCase("false")) {
            return false;
        }

        throw new IllegalArgumentException(
                CONSOLE + " must be true or false, got " + value);
    }
}
