// SPDX-License-Identifier: Apache-2.0

package com.phoenix.events;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.Map;

import org.junit.jupiter.api.Test;

class EventLogConfigTest {

    @Test
    void theLogIsOffUnlessAFileIsNamed() {

        EventLogConfig config = EventLogConfig.from(Map.<String, String>of()::get);

        assertTrue(config.file().isEmpty());
        assertEquals(0, config.heartbeatEvery());
        assertEquals(EventLogConfig.DEFAULT_QUEUE_CAPACITY, config.queueCapacity());
        assertTrue(EventLogConfig.from(Map.of(EventLogConfig.FILE, "  ")::get).file().isEmpty());
    }

    @Test
    void readsEverySetting() {

        EventLogConfig config = EventLogConfig.from(Map.of(
                EventLogConfig.FILE, "runs/events.jsonl",
                EventLogConfig.HEARTBEAT_EVERY, "12",
                EventLogConfig.QUEUE_CAPACITY, "64")::get);

        assertEquals(Path.of("runs/events.jsonl"), config.file().orElseThrow());
        assertEquals(12, config.heartbeatEvery());
        assertEquals(64, config.queueCapacity());
    }

    @Test
    void invalidValuesNameTheProperty() {

        IllegalArgumentException notANumber = assertThrows(IllegalArgumentException.class,
                () -> EventLogConfig.from(Map.of(EventLogConfig.HEARTBEAT_EVERY, "often")::get));
        IllegalArgumentException negative = assertThrows(IllegalArgumentException.class,
                () -> EventLogConfig.from(Map.of(EventLogConfig.HEARTBEAT_EVERY, "-1")::get));
        IllegalArgumentException empty = assertThrows(IllegalArgumentException.class,
                () -> EventLogConfig.from(Map.of(EventLogConfig.QUEUE_CAPACITY, "0")::get));

        assertTrue(notANumber.getMessage().contains(EventLogConfig.HEARTBEAT_EVERY));
        assertTrue(negative.getMessage().contains(EventLogConfig.HEARTBEAT_EVERY));
        assertTrue(empty.getMessage().contains(EventLogConfig.QUEUE_CAPACITY));
    }
}
