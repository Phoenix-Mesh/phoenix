// SPDX-License-Identifier: Apache-2.0

package com.phoenix.testsupport;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import com.phoenix.events.EventLog;

/** Keeps every event in memory, in emission order. */
public final class RecordingEventLog implements EventLog {

    public record Recorded(String type, Map<String, ?> fields) {}

    private final List<Recorded> events = new CopyOnWriteArrayList<>();
    private final int heartbeatEvery;

    public RecordingEventLog() {
        this(0);
    }

    public RecordingEventLog(int heartbeatEvery) {
        this.heartbeatEvery = heartbeatEvery;
    }

    @Override
    public boolean enabled() {
        return true;
    }

    @Override
    public void emit(String type, Map<String, ?> fields) {
        events.add(new Recorded(type, fields));
    }

    @Override
    public int heartbeatEvery() {
        return heartbeatEvery;
    }

    public List<Recorded> all() {
        return List.copyOf(events);
    }

    public List<Recorded> ofType(String type) {
        return events.stream().filter(event -> event.type().equals(type)).toList();
    }

    public List<String> types() {
        return events.stream().map(Recorded::type).toList();
    }
}
