// SPDX-License-Identifier: Apache-2.0

package com.phoenix.events;

import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Optional;
import java.util.function.Function;

/**
 * Event log settings, read from {@code phoenix.eventLog*} system properties.
 * Invalid values stop Core at startup with a message naming the property.
 *
 * @param file           where to append events; empty turns the log off
 * @param heartbeatEvery record every n-th heartbeat of each node; 0 records none
 * @param queueCapacity  events that may wait for the writer before new ones are
 *                       dropped and counted
 */
public record EventLogConfig(
        Optional<Path> file,
        int heartbeatEvery,
        int queueCapacity
) {

    public static final String FILE = "phoenix.eventLog";
    public static final String HEARTBEAT_EVERY = "phoenix.eventLog.heartbeatEvery";
    public static final String QUEUE_CAPACITY = "phoenix.eventLog.queueCapacity";

    static final int DEFAULT_QUEUE_CAPACITY = 8192;

    public static EventLogConfig fromSystemProperties() {
        return from(System::getProperty);
    }

    /** @throws IllegalArgumentException naming the invalid property */
    public static EventLogConfig from(Function<String, String> properties) {

        String file = properties.apply(FILE);
        Optional<Path> path = Optional.empty();

        if (file != null && !file.isBlank()) {
            try {
                path = Optional.of(Path.of(file.strip()));
            } catch (InvalidPathException exception) {
                throw new IllegalArgumentException(
                        FILE + " is not a valid path: " + file, exception);
            }
        }

        return new EventLogConfig(
                path,
                integer(properties, HEARTBEAT_EVERY, 0, 0),
                integer(properties, QUEUE_CAPACITY, DEFAULT_QUEUE_CAPACITY, 1));
    }

    private static int integer(
            Function<String, String> properties,
            String name,
            int defaultValue,
            int minimum) {

        String value = properties.apply(name);

        if (value == null || value.isBlank()) {
            return defaultValue;
        }

        try {
            int parsed = Integer.parseInt(value.strip());

            if (parsed < minimum) {
                throw new IllegalArgumentException(
                        name + " must be at least " + minimum + ", got " + value);
            }

            return parsed;

        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(
                    name + " must be a whole number, got " + value, exception);
        }
    }
}
