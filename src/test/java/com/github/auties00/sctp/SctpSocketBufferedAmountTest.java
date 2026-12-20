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

import com.github.auties00.sctp.support.SyncPushPipe;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The buffered amounts of a socket, which callers read without its internal lock: a read never
 * waits for a thread that holds the lock, returns what that thread sees, and the total is the
 * sum of the streams' amounts.
 */
@Timeout(60)
class SctpSocketBufferedAmountTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final PayloadProtocolId BINARY = PayloadProtocolId.of(53);
    private static final StreamId FIRST = StreamId.of(1);
    private static final StreamId SECOND = StreamId.of(700);

    @Test
    @DisplayName("reads the stream and total amounts while another thread holds the socket's lock")
    void readsWithoutTheLock() throws Exception {
        var pipe = SyncPushPipe.pair();
        var passive = builder(pipe[1], "Z").unconnected();
        var active = builder(pipe[0], "A").connect(TIMEOUT);
        try {
            pipe[0].dropping = true;
            var first = active.selectStream(FIRST);
            var second = active.selectStream(SECOND);
            assertTrue(first.prepareSend(BINARY).trySend(ByteBuffer.wrap(new byte[100_000])));
            assertTrue(second.prepareSend(BINARY).trySend(ByteBuffer.wrap(new byte[30_000])));
            assertTrue(first.bufferedAmount() > 0, "the congestion window holds back some bytes");
            assertTrue(second.bufferedAmount() > 0, "the congestion window holds back some bytes");
            assertEquals(first.bufferedAmount() + second.bufferedAmount(), active.totalBufferedAmount());

            // The cancellation condition of a buffered amount wait runs with the socket's lock held
            var inside = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var seen = new AtomicReference<int[]>();
            var waiter = Thread.ofVirtual().start(() -> {
                try {
                    first.awaitBufferedAmount(0, TIMEOUT, () -> {
                        if (seen.get() == null) {
                            seen.set(new int[]{first.bufferedAmount(), second.bufferedAmount(),
                                    active.totalBufferedAmount()});
                            inside.countDown();
                            try {
                                release.await();
                            } catch (InterruptedException exception) {
                                Thread.currentThread().interrupt();
                            }
                        }
                        return true;
                    });
                } catch (Exception exception) {
                    throw new AssertionError(exception);
                }
            });
            assertTrue(inside.await(10, TimeUnit.SECONDS));
            try {
                var read = assertTimeoutPreemptively(Duration.ofSeconds(5), () -> new int[]{
                        first.bufferedAmount(), second.bufferedAmount(), active.totalBufferedAmount()});
                assertEquals(seen.get()[0], read[0]);
                assertEquals(seen.get()[1], read[1]);
                assertEquals(seen.get()[2], read[2]);
            } finally {
                release.countDown();
            }
            waiter.join(TIMEOUT);
            assertFalse(waiter.isAlive());

            pipe[0].dropping = false;
            assertNotNull(passive.receive(TIMEOUT));
            assertNotNull(passive.receive(TIMEOUT));
            assertTrue(first.awaitBufferedAmount(0, TIMEOUT));
            assertTrue(second.awaitBufferedAmount(0, TIMEOUT));
            assertEquals(0, first.bufferedAmount());
            assertEquals(0, second.bufferedAmount());
            assertEquals(0, active.totalBufferedAmount());
        } finally {
            active.close();
            passive.close();
        }
    }

    private static SctpSocket.Builder.Addressed builder(SyncPushPipe transport, String name) {
        return SctpSocket.builder(transport)
                .name(name)
                .random(new Random(name.hashCode()))
                .retransmissionTimeoutInitial(Duration.ofMillis(100))
                .retransmissionTimeoutMin(Duration.ofMillis(100))
                .retransmissionTimeoutMax(Duration.ofMillis(200))
                .delayedAcknowledgementMaxTimeout(Duration.ofMillis(10))
                .heartbeatInterval(Duration.ZERO);
    }
}
