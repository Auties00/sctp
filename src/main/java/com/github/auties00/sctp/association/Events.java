// Copyright 2025 The dcSCTP Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.association.EventSink;

import java.util.ArrayDeque;

/**
 * The socket's default {@link EventSink}: a plain FIFO queue of {@link SocketEvent}s.
 */
public final class Events implements EventSink {
    private final ArrayDeque<SocketEvent> events;

    /**
     * Creates an empty event queue.
     */
    public Events() {
        this.events = new ArrayDeque<>();
    }

    @Override
    public void add(SocketEvent event) {
        events.addLast(event);
    }

    @Override
    public SocketEvent nextEvent() {
        return events.pollFirst(); // null when empty
    }
}
