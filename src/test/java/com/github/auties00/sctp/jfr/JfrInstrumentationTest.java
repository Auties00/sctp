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

import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.association.SendOptions;
import jdk.jfr.Configuration;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.exchangePackets;
import static com.github.auties00.sctp.support.SocketTestHarness.toArray;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Smoke test for the JDK Flight Recorder instrumentation: runs a two-socket exchange while a
 * {@link Recording} is active and asserts that the core {@code "SCTP"}-category events were
 * committed. Deliberately robust: it only asserts that the event types appear (plus basic value
 * sanity), never exact counts, as the number of packets exchanged is an implementation detail.
 */
final class JfrInstrumentationTest {
    @Test
    void twoSocketExchangeEmitsPacketAndStateEvents(@TempDir Path tempDir) throws Exception {
        try (var recording = new Recording()) {
            recording.enable("sctp.PacketSent");
            recording.enable("sctp.PacketReceived");
            recording.enable("sctp.AssociationState");
            recording.enable("sctp.RttMeasured");
            recording.enable("sctp.Retransmit");
            recording.enable("sctp.CongestionWindow");
            recording.start();

            var payload = "hello, flight recorder".getBytes(StandardCharsets.UTF_8);
            try (var socketA = createSocket("A"); var socketZ = createSocket("Z")) {
                connectSockets(socketA, socketZ);
                socketA.send(
                        new Message(new StreamId(1), new PayloadProtocolId(53),
                                ByteBuffer.wrap(payload)),
                        SendOptions.defaults());
                exchangePackets(socketA, socketZ);

                var received = socketZ.nextMessage();
                assertTrue(received.isPresent(), "the sent message should have been delivered");
                assertArrayEquals(payload, toArray(received.get().payload()));
            }

            recording.stop();
            var dump = tempDir.resolve("sctp-jfr-smoke.jfr");
            recording.dump(dump);

            var eventNames = new HashSet<String>();
            for (var event : RecordingFile.readAllEvents(dump)) {
                var name = event.getEventType().getName();
                eventNames.add(name);
                // Value sanity, robust against packet counts: every packet event carries a
                // non-empty packet with at least one chunk.
                if (name.equals("sctp.PacketSent") || name.equals("sctp.PacketReceived")) {
                    assertTrue(event.getInt("size") > 0,
                            () -> name + " should carry a positive packet size");
                    assertTrue(event.getInt("chunkCount") > 0,
                            () -> name + " should carry at least one chunk");
                }
                if (name.equals("sctp.AssociationState")) {
                    assertTrue(event.getString("from") != null
                                    && !event.getString("from").isEmpty(),
                            "sctp.AssociationState should carry the state transitioned from");
                    assertTrue(event.getString("to") != null
                                    && !event.getString("to").isEmpty(),
                            "sctp.AssociationState should carry the state transitioned to");
                }
            }

            assertTrue(eventNames.contains("sctp.PacketSent"),
                    () -> "expected at least one sctp.PacketSent event, recorded: " + eventNames);
            assertTrue(eventNames.contains("sctp.PacketReceived"),
                    () -> "expected at least one sctp.PacketReceived event, recorded: "
                            + eventNames);
            assertTrue(eventNames.contains("sctp.AssociationState"),
                    () -> "expected at least one sctp.AssociationState event, recorded: "
                            + eventNames);
        }
    }
    /** The events that fire per packet, which a recording records only when it enables them. */
    private static final Set<String> PER_PACKET_EVENTS =
            Set.of("sctp.PacketSent", "sctp.PacketReceived", "sctp.RttMeasured");

    @Test
    void defaultSettingsRecordNoPerPacketEvents(@TempDir Path tempDir) throws Exception {
        // The JDK's default settings do not list the sctp events, so each takes its annotations'
        // defaults: an always-on production recording must not record every packet
        try (var recording = new Recording(Configuration.getConfiguration("default"))) {
            recording.start();
            exchangeOneMessage();
            recording.stop();
            var events = dump(recording, tempDir.resolve("sctp-jfr-default.jfr"));
            var names = new HashSet<String>();
            events.forEach(event -> names.add(event.getEventType().getName()));
            for (var perPacket : PER_PACKET_EVENTS) {
                assertFalse(names.contains(perPacket),
                        () -> perPacket + " was recorded under the default settings");
            }
            assertTrue(names.contains("sctp.AssociationState"),
                    () -> "expected sctp.AssociationState under the default settings, recorded: "
                            + names);
        }
    }

    @Test
    void enabledPerPacketEventsRecordNoStackTrace(@TempDir Path tempDir) throws Exception {
        try (var recording = new Recording()) {
            PER_PACKET_EVENTS.forEach(recording::enable);
            recording.start();
            exchangeOneMessage();
            recording.stop();
            var seen = new HashSet<String>();
            for (var event : dump(recording, tempDir.resolve("sctp-jfr-enabled.jfr"))) {
                var name = event.getEventType().getName();
                if (PER_PACKET_EVENTS.contains(name)) {
                    seen.add(name);
                    assertNull(event.getStackTrace(), () -> name + " recorded a stack trace");
                }
            }
            assertTrue(seen.containsAll(Set.of("sctp.PacketSent", "sctp.PacketReceived")),
                    () -> "expected the enabled packet events, recorded: " + seen);
        }
    }

    private static void exchangeOneMessage() throws Exception {
        var payload = "hello, flight recorder".getBytes(StandardCharsets.UTF_8);
        try (var socketA = createSocket("A"); var socketZ = createSocket("Z")) {
            connectSockets(socketA, socketZ);
            socketA.send(
                    new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(payload)),
                    SendOptions.defaults());
            exchangePackets(socketA, socketZ);
            assertTrue(socketZ.nextMessage().isPresent(), "the sent message should have been delivered");
        }
    }

    private static List<RecordedEvent> dump(Recording recording, Path file) throws Exception {
        recording.dump(file);
        return RecordingFile.readAllEvents(file);
    }
}
