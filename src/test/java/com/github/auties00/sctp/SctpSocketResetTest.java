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

package com.github.auties00.sctp;

import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.exception.AssociationAbortedException;
import com.github.auties00.sctp.packet.PacketParseException;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.chunk.Chunk;
import com.github.auties00.sctp.packet.chunk.ReConfigChunk;
import com.github.auties00.sctp.packet.parameter.Parameter;
import com.github.auties00.sctp.packet.parameter.ReconfigurationResponseParameter;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Stream resets and transport failures of the blocking {@link SctpSocket} at scale and against an
 * uncooperative peer, over an in-memory {@link PacketTransport} pair whose sends a test can
 * rewrite or make fail.
 */
class SctpSocketResetTest {
    private static final Duration TEST_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final PayloadProtocolId PROTOCOL = PayloadProtocolId.of(53);
    private static final int MTU = 1191;

    /**
     * One end of an in-memory datagram pipe: what it sends goes, through {@link #filter}, to its
     * peer's inbox; the largest datagram it sent is recorded.
     */
    private static final class Pipe implements PacketTransport {
        private static final ByteBuffer END = ByteBuffer.allocate(0);

        private final LinkedBlockingQueue<ByteBuffer> inbox = new LinkedBlockingQueue<>();
        private final AtomicInteger largestSent = new AtomicInteger();
        private volatile Pipe peer;
        private volatile UnaryOperator<byte[]> filter = UnaryOperator.identity();

        static Pipe[] pair() {
            var first = new Pipe();
            var second = new Pipe();
            first.peer = second;
            second.peer = first;
            return new Pipe[]{first, second};
        }

        @Override
        public ByteBuffer receive() throws IOException {
            try {
                var next = inbox.take();
                return next == END ? null : next;
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted", exception);
            }
        }

        @Override
        public void send(ByteBuffer packet) {
            var bytes = new byte[packet.remaining()];
            packet.get(packet.position(), bytes);
            largestSent.accumulateAndGet(bytes.length, Math::max);
            var filtered = filter.apply(bytes);
            if (filtered != null) {
                peer.inbox.add(ByteBuffer.wrap(filtered));
            }
        }

        @Override
        public void close() {
            inbox.add(END);
        }
    }

    private static SctpSocket.Builder.Addressed builderFor(Pipe transport, String name) {
        return SctpSocket.builder(transport)
                .name(name)
                .random(new Random(name.hashCode()))
                .maxTransmissionUnit(MTU)
                .retransmissionTimeoutInitial(Duration.ofMillis(100))
                .retransmissionTimeoutMin(Duration.ofMillis(100))
                .retransmissionTimeoutMax(Duration.ofMillis(100))
                .delayedAcknowledgementMaxTimeout(Duration.ofMillis(10))
                .heartbeatInterval(Duration.ZERO);
    }

    /**
     * {@return a filter that turns every Re-configuration Response of the first {@code count}
     * packets carrying one into "In progress"}
     */
    private static UnaryOperator<byte[]> answerInProgress(int count) {
        var left = new AtomicInteger(count);
        return packet -> {
            if (left.get() <= 0) {
                return packet;
            }
            var rewritten = answerInProgress(packet);
            if (rewritten == null) {
                return packet;
            }
            left.decrementAndGet();
            return rewritten;
        };
    }

    /**
     * {@return {@code packet} with every Re-configuration Response it carries turned into "In
     * progress", or {@code null} if it carries none}
     */
    private static byte[] answerInProgress(byte[] packet) {
        SctpPacket parsed;
        try {
            parsed = SctpPacket.fromBytes(packet, SctpOptions.defaults());
        } catch (PacketParseException exception) {
            return null;
        }
        var rewritten = false;
        var chunks = new ArrayList<Chunk>();
        for (var chunk : parsed.chunks()) {
            if (chunk instanceof ReConfigChunk(var parameters)) {
                var answered = new ArrayList<Parameter>();
                for (var parameter : parameters) {
                    if (parameter instanceof ReconfigurationResponseParameter response) {
                        answered.add(new ReconfigurationResponseParameter(response.responseSeqNbr(),
                                ReconfigurationResponseParameter.Result.IN_PROGRESS, response.nextTsns()));
                        rewritten = true;
                    } else {
                        answered.add(parameter);
                    }
                }
                chunks.add(new ReConfigChunk(answered));
            } else {
                chunks.add(chunk);
            }
        }
        if (!rewritten) {
            return null;
        }
        var header = parsed.commonHeader();
        var builder = SctpPacket.builder(header.verificationTag(), header.sourcePort(),
                header.destinationPort(), 65535);
        chunks.forEach(builder::add);
        return builder.build();
    }

    @Test
    void resetStreamsSplitsManyStreamsIntoRequestsThatFitThePacket() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var pipes = Pipe.pair();
            var seen = ConcurrentHashMap.<StreamId>newKeySet();
            try (var passive = builderFor(pipes[0], "A")
                    .onIncomingStreamsReset(streams -> streams.forEach(stream -> seen.add(stream.id())))
                    .unconnected();
                 var active = builderFor(pipes[1], "Z").connect(CONNECT_TIMEOUT)) {
                var streams = new ArrayList<StreamId>();
                for (var id = 0; id < 3000; id++) {
                    streams.add(StreamId.of(id));
                }
                assertEquals(Set.of(), active.resetStreams(streams));
                // 3000 streams take 6 KB as one request: they must travel as several
                assertTrue(pipes[1].largestSent.get() <= MTU,
                        "a packet of " + pipes[1].largestSent.get() + " bytes exceeds the MTU of " + MTU);
                var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (seen.size() < streams.size() && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
                assertEquals(Set.copyOf(streams), Set.copyOf(seen));

                // The association still carries data afterwards
                active.selectStream(StreamId.of(1)).send(PROTOCOL, ByteBuffer.wrap(new byte[]{1}));
                assertNotNull(passive.receive(Duration.ofSeconds(10)));
            }
        });
    }

    @Test
    void resetRetriedWhileThePeerAnswersInProgressAfterAcknowledgingTheData() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var pipes = Pipe.pair();
            try (var passive = builderFor(pipes[0], "A").unconnected();
                 var active = builderFor(pipes[1], "Z").connect(CONNECT_TIMEOUT)) {
                var stream = active.selectStream(StreamId.of(3));
                stream.send(PROTOCOL, ByteBuffer.wrap(new byte[]{1, 2, 3}));
                assertNotNull(passive.receive(Duration.ofSeconds(10)));
                // The peer answers "In progress" four times although it acknowledged the only
                // message sent, as usrsctp does after a FORWARD-TSN covered the request, then
                // performs the reset: giving up would keep the stream's old sequence numbers
                pipes[0].filter = answerInProgress(4);
                stream.reset();

                pipes[0].filter = UnaryOperator.identity();
                var next = new byte[]{4, 5, 6};
                stream.send(PROTOCOL, ByteBuffer.wrap(next));
                var received = passive.receive(Duration.ofSeconds(5));
                assertNotNull(received, "the message sent on the stream after its reset never reached the peer");
                var payload = new byte[received.payload().remaining()];
                received.payload().get(payload);
                assertArrayEquals(next, payload);
            }
        });
    }

    @Test
    void uncheckedTransportFailureKillsTheAssociation() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var pipes = Pipe.pair();
            try (var passive = builderFor(pipes[0], "A").unconnected();
                 var active = builderFor(pipes[1], "Z").connect(CONNECT_TIMEOUT)) {
                pipes[1].filter = _ -> {
                    throw new IllegalArgumentException("datagram too large for the transport");
                };
                active.selectStream(StreamId.of(1)).send(PROTOCOL, ByteBuffer.wrap(new byte[]{1}));
                // The writer that hit the failure must have killed the association, so a blocked
                // receive ends instead of waiting on an association that can no longer send
                assertThrows(AssociationAbortedException.class, active::receive);
            }
        });
    }
}
