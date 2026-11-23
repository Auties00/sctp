// Copyright 2026 The dcSCTP Authors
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

package com.github.auties00.sctp.jfr;

import jdk.jfr.Category;
import jdk.jfr.DataAmount;
import jdk.jfr.Description;
import jdk.jfr.Enabled;
import jdk.jfr.Event;
import jdk.jfr.Label;
import jdk.jfr.Name;
import jdk.jfr.StackTrace;

/**
 * JFR event emitted when a received SCTP packet is successfully parsed.
 *
 * <p>Emitters must guard with {@link #enabled()} and construct the event object only when it
 * returns true, so that the disabled cost on the packet path is a single static check and no
 * allocation.
 *
 * <p>The event fires for every packet, so it is disabled unless a recording enables it, and
 * records no stack trace unless the recording asks for one: a recording that does not list it,
 * such as one started with the JDK's {@code default} or {@code profile} settings, pays only the
 * static check.
 */
@Name("sctp.PacketReceived")
@Label("SCTP Packet Received")
@Description("A received SCTP packet was parsed and processed")
@Category("SCTP")
@Enabled(false)
@StackTrace(false)
public final class PacketReceivedEvent extends Event {
    /**
     * A never-committed instance used only for the static {@link #enabled()} check: JFR keeps the
     * enabled state in per-class metadata, so any instance answers for the whole event type.
     */
    private static final PacketReceivedEvent PROBE = new PacketReceivedEvent();

    /**
     * The size of the received packet, including the common header, in bytes.
     */
    @Label("Packet Size")
    @DataAmount
    public int size;

    /**
     * The number of chunks the packet carries.
     */
    @Label("Chunk Count")
    public int chunkCount;

    /**
     * Returns whether this event type is enabled by at least one running recording.
     *
     * @return true if the event should be constructed and committed
     */
    public static boolean enabled() {
        return PROBE.isEnabled();
    }
}
