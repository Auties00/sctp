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

import com.github.auties00.sctp.exception.AssociationAbortedException;
import com.github.auties00.sctp.support.SyncPushPipe;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * The clock a socket and a channel measure protocol time on: a clock advanced by hand, frozen in
 * between, fires the retransmission timer when it moves past the timeout and never on real time,
 * and the time a channel reports until its next timer follows the clock to the nanosecond.
 */
@Timeout(60)
class SctpClockTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final PayloadProtocolId BINARY = PayloadProtocolId.of(53);
    private static final StreamId STREAM = StreamId.of(1);
    private static final Duration RETRANSMISSION_TIMEOUT = Duration.ofMillis(100);

    /**
     * A clock that moves only when the test advances it, starting far from zero so the epoch
     * every endpoint takes from it is not the origin of the timeline.
     */
    private static final class ManualClock implements SctpClock {
        private final AtomicLong nanos = new AtomicLong(1_000_000_000_000L);
        final AtomicInteger reads = new AtomicInteger();

        @Override
        public long nanos() {
            reads.incrementAndGet();
            return nanos.get();
        }

        void advance(Duration duration) {
            nanos.addAndGet(duration.toNanos());
        }
    }

    @Test
    @DisplayName("returns one system clock, which follows System.nanoTime")
    void systemClock() {
        var clock = SctpClock.system();
        assertSame(clock, SctpClock.system());
        var before = System.nanoTime();
        var reading = clock.nanos();
        assertTrue(reading - before >= 0);
        assertTrue(System.nanoTime() - reading >= 0);
    }

    @Test
    @DisplayName("rejects a null clock on both builders")
    void rejectsNull() throws IOException {
        var pipe = SyncPushPipe.pair();
        assertThrows(NullPointerException.class, () -> SctpSocket.builder(pipe[0]).clock(null));
        try (var transport = DatagramChannel.open()) {
            transport.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), 9));
            transport.configureBlocking(false);
            assertThrows(NullPointerException.class, () -> SctpChannel.builder(transport).clock(null));
        }
    }

    @Test
    @DisplayName("retransmits on a socket only once its clock passes the timeout, then on runDueTimers")
    void socketTimersFollowTheClock() throws Exception {
        var clock = new ManualClock();
        var pipe = SyncPushPipe.pair();
        var passive = socketBuilder(pipe[1], "Z", clock).unconnected();
        var active = socketBuilder(pipe[0], "A", clock).connect(TIMEOUT);
        try {
            assertTrue(clock.reads.get() > 0, "the sockets read their clock");
            pipe[0].dropping = true;
            active.selectStream(STREAM).send(BINARY, ByteBuffer.wrap(new byte[]{1, 2, 3}));
            // Several retransmission timeouts of real time pass on a clock that stands still
            Thread.sleep(RETRANSMISSION_TIMEOUT.multipliedBy(4).toMillis());
            assertEquals(0, active.metrics().orElseThrow().retransmittedPackets());
            pipe[0].dropping = false;
            assertNull(passive.receive(Duration.ZERO));

            clock.advance(RETRANSMISSION_TIMEOUT.minusMillis(1));
            active.runDueTimers();
            assertEquals(0, active.metrics().orElseThrow().retransmittedPackets());

            clock.advance(Duration.ofMillis(1));
            active.runDueTimers();
            assertEquals(1, active.metrics().orElseThrow().retransmittedPackets());
            var message = passive.receive(TIMEOUT);
            assertNotNull(message);
            assertEquals(3, message.payload().remaining());
        } finally {
            active.close();
            passive.close();
        }
    }

    @Test
    @DisplayName("tells the message handler, before runDueTimers returns, that its timers exhausted the retransmissions")
    void runDueTimersReportsTheEnd() throws Exception {
        var clock = new ManualClock();
        var pipe = SyncPushPipe.pair();
        // A retransmission timeout far longer than the test, so the timer thread, which sleeps on
        // real time, never fires a timer the test's own calls did not fire first
        var timeout = Duration.ofSeconds(120);
        var passive = socketBuilder(pipe[1], "Z", clock).unconnected();
        var active = socketBuilder(pipe[0], "A", clock)
                .retransmissionTimeoutInitial(timeout)
                .retransmissionTimeoutMin(timeout)
                .retransmissionTimeoutMax(timeout)
                .maxRetransmissions(1)
                .connect(TIMEOUT);
        var ends = new CopyOnWriteArrayList<Thread>();
        active.startDelivery(new MessageHandler() {
            @Override
            public void onMessage(Message message) {
            }

            @Override
            public void onEnd(AssociationAbortedException reason) {
                ends.add(Thread.currentThread());
            }
        });
        try {
            pipe[0].dropping = true;
            active.selectStream(STREAM).send(BINARY, ByteBuffer.wrap(new byte[]{1, 2, 3}));
            for (var round = 0; round < 10 && active.state() != SocketState.CLOSED; round++) {
                assertEquals(List.of(), ends);
                clock.advance(timeout.plusSeconds(1));
                active.runDueTimers();
            }
            assertEquals(SocketState.CLOSED, active.state());
            assertEquals(List.of(Thread.currentThread()), ends);
            active.runDueTimers();
            assertEquals(1, ends.size());
        } finally {
            active.close();
            passive.close();
        }
        assertEquals(1, ends.size(), "the end is told once");
    }

    @Test
    @DisplayName("reports the time until a channel's next timer by its clock, to the nanosecond")
    void channelTimersFollowTheClock() throws Exception {
        var clock = new ManualClock();
        var transports = loopbackTransportPair();
        try (var passive = channelBuilder(transports[0], "Z", clock).unconnected();
             var active = channelBuilder(transports[1], "A", clock).connect()) {
            pumpUntilConnected(passive, active);
            assertSame(SctpChannel.NO_TIMEOUT, active.nextTimeout());

            active.selectStream(STREAM).send(BINARY, ByteBuffer.wrap(new byte[]{1, 2, 3}));
            var timeout = active.nextTimeout();
            assertNotEquals(SctpChannel.NO_TIMEOUT, timeout);
            assertTrue(timeout.isPositive(), "the retransmission timer runs: " + timeout);

            // The passive channel is never processed again, so nothing acknowledges the message
            Thread.sleep(RETRANSMISSION_TIMEOUT.multipliedBy(4).toMillis());
            active.process();
            assertEquals(timeout, active.nextTimeout());
            assertEquals(0, active.metrics().orElseThrow().retransmittedPackets());

            clock.advance(Duration.ofMillis(40));
            assertEquals(timeout.minusMillis(40), active.nextTimeout());

            clock.advance(timeout.minusMillis(40));
            assertEquals(Duration.ZERO, active.nextTimeout());
            active.process();
            assertEquals(1, active.metrics().orElseThrow().retransmittedPackets());
            assertTrue(active.nextTimeout().isPositive());
        }
    }

    private static SctpSocket.Builder.Addressed socketBuilder(SyncPushPipe transport, String name,
                                                             SctpClock clock) {
        return SctpSocket.builder(transport)
                .name(name)
                .random(new Random(name.hashCode()))
                .clock(clock)
                .retransmissionTimeoutInitial(RETRANSMISSION_TIMEOUT)
                .retransmissionTimeoutMin(RETRANSMISSION_TIMEOUT)
                .retransmissionTimeoutMax(RETRANSMISSION_TIMEOUT)
                .delayedAcknowledgementMaxTimeout(Duration.ofMillis(10))
                .heartbeatInterval(Duration.ZERO);
    }

    private static SctpChannel.Builder.Addressed channelBuilder(DatagramChannel transport, String name,
                                                               SctpClock clock) {
        return SctpChannel.builder(transport)
                .name(name)
                .random(new Random(name.hashCode()))
                .clock(clock)
                .retransmissionTimeoutInitial(RETRANSMISSION_TIMEOUT)
                .retransmissionTimeoutMin(RETRANSMISSION_TIMEOUT)
                .retransmissionTimeoutMax(RETRANSMISSION_TIMEOUT)
                .delayedAcknowledgementMaxTimeout(Duration.ofMillis(10))
                .heartbeatInterval(Duration.ZERO);
    }

    private static DatagramChannel[] loopbackTransportPair() throws IOException {
        var first = DatagramChannel.open();
        var second = DatagramChannel.open();
        first.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
        second.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
        first.connect(second.getLocalAddress());
        second.connect(first.getLocalAddress());
        first.configureBlocking(false);
        second.configureBlocking(false);
        return new DatagramChannel[]{first, second};
    }

    /**
     * Processes both channels until both polled their connected event; the handshake needs no
     * timer, so it completes on a clock that stands still.
     */
    private static void pumpUntilConnected(SctpChannel... channels) throws Exception {
        var connected = new boolean[channels.length];
        var deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (true) {
            var all = true;
            for (var index = 0; index < channels.length; index++) {
                channels[index].process();
                for (var event = channels[index].pollEvent(); event.isPresent();
                     event = channels[index].pollEvent()) {
                    if (event.get() instanceof SocketEvent.Connected) {
                        connected[index] = true;
                    }
                }
                all &= connected[index];
            }
            if (all) {
                return;
            }
            if (System.nanoTime() > deadline) {
                fail("the channels did not connect");
            }
            Thread.sleep(1);
        }
    }
}
