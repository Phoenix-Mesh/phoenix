// SPDX-License-Identifier: Apache-2.0

package com.phoenix.events;

import java.io.Writer;
import java.time.Clock;
import java.util.UUID;

/** Builds sinks on any writer for tests outside this package. */
public final class TestSinks {

    private TestSinks() {
    }

    public static JsonlEventSink sink(Writer out, int queueCapacity, Clock clock) {
        return new JsonlEventSink(out, queueCapacity, 0, clock, System::nanoTime,
                UUID.randomUUID().toString());
    }
}
