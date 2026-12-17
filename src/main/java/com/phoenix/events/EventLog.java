// SPDX-License-Identifier: Apache-2.0

package com.phoenix.events;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Machine-readable record of what Core did: node registrations and state
 * changes, task submissions, placement decisions and every phase of every
 * attempt. The format is specified in {@code docs/event-log.md}.
 *
 * <p>The console output is unaffected; the event log exists next to it, for
 * experiments and analysis. It is off unless {@code phoenix.eventLog} names a
 * file, in which case Core writes JSON Lines through {@link JsonlEventSink}.
 *
 * <p>{@link #emit(String, Map)} never blocks and never throws: lifecycle,
 * placement and transport threads call it inline. Callers that would do real
 * work to build an event's fields check {@link #enabled()} first.
 */
public interface EventLog extends AutoCloseable {

    /** Discards every event. The default when no event log is configured. */
    EventLog NONE = new EventLog() {

        @Override
        public boolean enabled() {
            return false;
        }

        @Override
        public void emit(String type, Map<String, ?> fields) {
            // discarded
        }
    };

    /** False when events are discarded, so callers can skip building them. */
    boolean enabled();

    /**
     * Records one event. The log stamps it with its sequence number, wall
     * clock and monotonic time at the moment of this call.
     *
     * @param type   event type, for example {@code attempt.started}
     * @param fields type-specific fields; values are strings, numbers,
     *               booleans, {@code null}, lists or nested maps of those.
     *               The map must not be changed after the call.
     */
    void emit(String type, Map<String, ?> fields);

    /**
     * Every how many heartbeats of a node one {@code node.heartbeat} event is
     * recorded; 0 records none.
     */
    default int heartbeatEvery() {
        return 0;
    }

    /**
     * Monotonic time in nanoseconds, from the same source as the events'
     * {@code mono} field. Used to measure durations reported inside events,
     * such as a placement decision's time.
     */
    default long nanoTime() {
        return System.nanoTime();
    }

    /**
     * Writes every event still queued and closes the log. Events emitted
     * afterwards are discarded. Idempotent.
     */
    @Override
    default void close() {
        // nothing to close
    }

    /**
     * Builds an event's fields from alternating keys and values, keeping
     * their order and allowing {@code null} values.
     */
    static Map<String, Object> fields(Object... keysAndValues) {

        if (keysAndValues.length % 2 != 0) {
            throw new IllegalArgumentException("fields come in key-value pairs");
        }

        Map<String, Object> fields = new LinkedHashMap<>();

        for (int i = 0; i < keysAndValues.length; i += 2) {
            fields.put((String) keysAndValues[i], keysAndValues[i + 1]);
        }

        return fields;
    }
}
