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

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.SocketState;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.timer.SocketTime;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Replays the WebRTC handshake collision, where both endpoints open the association at once
 * (RFC 8841 makes both sides initiate), in every order the network can deliver the crossing
 * INIT, INIT ACK, COOKIE ECHO and COOKIE ACK chunks, including lost and duplicated COOKIE ACKs
 * and COOKIE ECHOs, and checks that the association then carries data both ways with the
 * verification tags both sides agree on (RFC 9260, sections 5.2.1 to 5.2.6).
 */
@DisplayName("Crossing handshakes")
class CrossingHandshakeTest {
    /**
     * The chunk types whose packets a schedule may also lose or duplicate.
     */
    private static final int COOKIE_ECHO = 10;
    private static final int COOKIE_ACK = 11;

    /**
     * How many network decisions a schedule makes before the remaining traffic is delivered in
     * order; deep enough for every handshake packet of both sides to be scheduled.
     */
    private static final int DEPTH = 9;

    /**
     * One decision of the simulated network.
     *
     * @param toZ   whether the packet travels from A to Z
     * @param index the position of the packet among those in flight in that direction
     * @param fate  what happens to it
     */
    private record Step(boolean toZ, int index, Fate fate) {
        @Override
        public String toString() {
            return (toZ ? "A>Z" : "Z>A") + "#" + index + ":" + fate;
        }
    }

    /**
     * What the network does with a packet.
     */
    private enum Fate {
        DELIVER, LOSE, DUPLICATE
    }

    /**
     * The two endpoints and the packets in flight between them.
     */
    private static final class Network {
        final Socket a = createSocket("A");
        final Socket z = createSocket("Z");
        final List<byte[]> toZ = new ArrayList<>();
        final List<byte[]> toA = new ArrayList<>();
        int connectedA;
        int connectedZ;
        final List<SocketEvent> otherA = new ArrayList<>();
        final List<SocketEvent> otherZ = new ArrayList<>();
        SocketTime now = SocketTime.zero();

        Network() {
            a.connect();
            z.connect();
            drain();
        }

        void drain() {
            for (var event = a.pollEvent(); event.isPresent(); event = a.pollEvent()) {
                switch (event.get()) {
                    case SocketEvent.SendPacket(var packet) -> toZ.add(packet);
                    case SocketEvent.Connected() -> connectedA++;
                    default -> otherA.add(event.get());
                }
            }
            for (var event = z.pollEvent(); event.isPresent(); event = z.pollEvent()) {
                switch (event.get()) {
                    case SocketEvent.SendPacket(var packet) -> toA.add(packet);
                    case SocketEvent.Connected() -> connectedZ++;
                    default -> otherZ.add(event.get());
                }
            }
        }

        List<Step> choices() {
            var result = new ArrayList<Step>();
            addChoices(result, true, toZ);
            addChoices(result, false, toA);
            return result;
        }

        private static void addChoices(List<Step> result, boolean toZ, List<byte[]> queue) {
            for (var index = 0; index < queue.size(); index++) {
                result.add(new Step(toZ, index, Fate.DELIVER));
                var type = chunkType(queue.get(index));
                if (type == COOKIE_ACK || type == COOKIE_ECHO) {
                    result.add(new Step(toZ, index, Fate.LOSE));
                    result.add(new Step(toZ, index, Fate.DUPLICATE));
                }
            }
        }

        void apply(Step step) {
            var queue = step.toZ() ? toZ : toA;
            var target = step.toZ() ? z : a;
            var packet = step.fate() == Fate.DUPLICATE ? queue.get(step.index()) : queue.remove(step.index());
            if (step.fate() != Fate.LOSE) {
                target.handleInput(packet);
            }
            drain();
        }

        /**
         * Delivers everything still in flight, in order, and lets the timers run until the
         * network is quiet, as the harness's packet exchange does.
         */
        void settle() {
            for (var round = 0; round < 10_000; round++) {
                if (!toZ.isEmpty()) {
                    z.handleInput(toZ.removeFirst());
                    drain();
                    continue;
                }
                if (!toA.isEmpty()) {
                    a.handleInput(toA.removeFirst());
                    drain();
                    continue;
                }
                var timeoutA = a.pollTimeout();
                var timeoutZ = z.pollTimeout();
                var next = timeoutA.compareTo(timeoutZ) <= 0 ? timeoutA : timeoutZ;
                if (next.equals(SocketTime.infiniteFuture())) {
                    return;
                }
                now = next;
                a.advanceTime(now);
                z.advanceTime(now);
                drain();
                if (toZ.isEmpty() && toA.isEmpty() && connectedA > 0 && connectedZ > 0) {
                    return;
                }
            }
            throw new AssertionError("the network never settled");
        }

        static int chunkType(byte[] packet) {
            return packet.length > 12 ? packet[12] & 0xFF : -1;
        }
    }

    @TestFactory
    @DisplayName("every interleaving, loss and duplication of the crossing handshake delivers data both ways")
    Stream<DynamicTest> everyInterleaving() {
        var schedules = new ArrayList<List<Step>>();
        explore(new ArrayList<>(), schedules);
        assertTrue(schedules.size() > 1000, "explored " + schedules.size() + " schedules");
        assertTrue(schedules.stream().anyMatch(schedule -> schedule.stream()
                .anyMatch(step -> step.fate() == Fate.LOSE)));
        assertTrue(schedules.stream().anyMatch(schedule -> schedule.stream()
                .anyMatch(step -> step.fate() == Fate.DUPLICATE)));
        // One dynamic test per group keeps the report readable while every schedule runs
        var groups = new ArrayList<DynamicTest>();
        var groupSize = 10_000;
        for (var start = 0; start < schedules.size(); start += groupSize) {
            var group = schedules.subList(start, Math.min(schedules.size(), start + groupSize));
            groups.add(DynamicTest.dynamicTest("schedules " + start + ".." + (start + group.size() - 1),
                    () -> group.forEach(CrossingHandshakeTest::verify)));
        }
        return groups.stream();
    }

    @Test
    @DisplayName("a lost then duplicated COOKIE ACK on both sides still lets each side's DATA through")
    void lostAndDuplicatedCookieAcks() {
        var network = new Network();
        // Both INITs cross; both INIT ACKs cross; both COOKIE ECHOs cross
        network.apply(new Step(true, 0, Fate.DELIVER));
        network.apply(new Step(false, 0, Fate.DELIVER));
        network.apply(new Step(true, 0, Fate.DELIVER));
        network.apply(new Step(false, 0, Fate.DELIVER));
        network.apply(new Step(true, 0, Fate.DELIVER));
        network.apply(new Step(false, 0, Fate.DELIVER));
        // The COOKIE ACKs: the first is lost, the second arrives twice
        assertEquals(COOKIE_ACK, Network.chunkType(network.toZ.getFirst()));
        network.apply(new Step(true, 0, Fate.LOSE));
        assertEquals(COOKIE_ACK, Network.chunkType(network.toA.getFirst()));
        network.apply(new Step(false, 0, Fate.DUPLICATE));
        network.apply(new Step(false, 0, Fate.DELIVER));
        verifyTraffic(network, List.of());
    }

    /**
     * Enumerates every schedule of at most {@link #DEPTH} network decisions, depth first,
     * replaying each prefix on fresh endpoints (the endpoints are deterministic).
     */
    private static void explore(List<Step> prefix, List<List<Step>> schedules) {
        var network = replay(prefix);
        var choices = network.choices();
        if (choices.isEmpty() || prefix.size() == DEPTH) {
            schedules.add(List.copyOf(prefix));
            return;
        }
        for (var choice : choices) {
            prefix.add(choice);
            explore(prefix, schedules);
            prefix.removeLast();
        }
    }

    private static Network replay(List<Step> schedule) {
        var network = new Network();
        for (var step : schedule) {
            network.apply(step);
        }
        return network;
    }

    private static void verify(List<Step> schedule) {
        verifyTraffic(replay(schedule), schedule);
    }

    private static void verifyTraffic(Network network, List<Step> schedule) {
        network.settle();
        var context = "schedule " + schedule + ", A events " + network.otherA + ", Z events "
                + network.otherZ;
        assertEquals(SocketState.CONNECTED, network.a.state(), context);
        assertEquals(SocketState.CONNECTED, network.z.state(), context);
        assertTrue(network.connectedA >= 1 && network.connectedZ >= 1, context);
        assertTrue(network.otherA.stream().noneMatch(SocketEvent.Aborted.class::isInstance), context);
        assertTrue(network.otherZ.stream().noneMatch(SocketEvent.Aborted.class::isInstance), context);
        // Both sides keep exactly one association: the verification tags agree crosswise
        var tcbA = network.a.association().tcb();
        var tcbZ = network.z.association().tcb();
        assertEquals(tcbA.myVerificationTag(), tcbZ.peerVerificationTag(), context);
        assertEquals(tcbZ.myVerificationTag(), tcbA.peerVerificationTag(), context);
        send(network.a, "from A");
        send(network.z, "from Z");
        network.drain();
        network.settle();
        assertEquals("from A", receive(network.z, context), context);
        assertEquals("from Z", receive(network.a, context), context);
        assertTrue(network.a.nextMessage().isEmpty(), context);
        assertTrue(network.z.nextMessage().isEmpty(), context);
    }

    private static void send(Socket socket, String text) {
        try {
            socket.send(new Message(new StreamId(1), new PayloadProtocolId(51),
                    ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8))), SendOptions.defaults());
        } catch (SendException exception) {
            throw new AssertionError(exception);
        }
    }

    private static String receive(Socket socket, String context) {
        var message = socket.nextMessage().orElseThrow(() -> new AssertionError("no message; " + context));
        var bytes = new byte[message.payload().remaining()];
        message.payload().duplicate().get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
