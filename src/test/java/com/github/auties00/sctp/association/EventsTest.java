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
//
// Ported to Java from dcsctp (https://github.com/webrtc/dcsctp), Copyright 2025 The dcSCTP Authors

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.LifecycleId;
import com.github.auties00.sctp.SocketEvent;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static com.github.auties00.sctp.support.EventAssertions.expectNoEvent;
import static com.github.auties00.sctp.support.EventAssertions.expectOnConnected;
import static com.github.auties00.sctp.support.EventAssertions.expectLifecycleFullySent;
import static org.junit.jupiter.api.Assertions.assertEquals;

class EventsTest {
    @Test
    void canEnqueueAndMatchEvents() {
        var events = new Events();
        events.add(new SocketEvent.Connected());
        events.add(new SocketEvent.Lifecycle.FullySent(new LifecycleId(123)));

        expectOnConnected(Optional.ofNullable(events.nextEvent()));
        assertEquals(
                new LifecycleId(123),
                expectLifecycleFullySent(Optional.ofNullable(events.nextEvent())));
        expectNoEvent(Optional.ofNullable(events.nextEvent()));
    }
}
