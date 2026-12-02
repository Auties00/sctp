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

package com.github.auties00.sctp.transmit;

import com.github.auties00.sctp.StreamId;
import org.junit.jupiter.api.Test;

import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StreamSchedulerTest {
    private static final int MTU = 1280;

    private record TestStreamConfig(int priority, int packetSize) {
    }

    private static int[] sendPackets(StreamScheduler q, TestStreamConfig[] streamConfigs, int packetCount) {
        var packetCounts = new int[streamConfigs.length];

        for (var idx = 0; idx < streamConfigs.length; idx++) {
            var config = streamConfigs[idx];
            q.setBytesRemaining(new StreamId(idx), config.packetSize(), config.priority(), true);
        }
        for (var i = 0; i < packetCount; i++) {
            var c = Objects.requireNonNull(produce(q, MTU));
            var idx = c.streamId().value();
            packetCounts[idx] += 1;
            var config = streamConfigs[idx];
            q.setBytesRemaining(c.streamId(), config.packetSize(), config.priority(), true);
        }

        return packetCounts;
    }

    private static StreamScheduler.Candidate produce(StreamScheduler s, int maxSize) {
        var peeked = s.peek(maxSize);
        if (peeked == null) {
            return null; // None
        }
        s.accept(peeked.streamId(), peeked.bytes());
        return peeked;
    }

    @Test
    void hasNoActiveStreams() {
        var s = new StreamScheduler(MTU);
        assertNull(produce(s, MTU));
    }

    @Test
    void canProduceFromSingleStream() {
        var s = new StreamScheduler(MTU);
        s.setBytesRemaining(new StreamId(1), 10, 0, false);
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 10), produce(s, MTU));
    }

    @Test
    void willRoundRobinBetweenStreams() {
        var s = new StreamScheduler(MTU);
        s.setBytesRemaining(new StreamId(1), 10, 0, false);
        s.setBytesRemaining(new StreamId(2), 10, 0, false);
        s.setBytesRemaining(new StreamId(3), 10, 0, false);
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 10), produce(s, MTU));
        s.setBytesRemaining(new StreamId(1), 10, 0, false);
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 10), produce(s, MTU));
        s.setBytesRemaining(new StreamId(2), 10, 0, false);
        assertEquals(new StreamScheduler.Candidate(new StreamId(3), 10), produce(s, MTU));
        s.setBytesRemaining(new StreamId(3), 10, 0, false);

        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 10), produce(s, MTU));
        s.setBytesRemaining(new StreamId(1), 10, 0, false);
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 10), produce(s, MTU));
        s.setBytesRemaining(new StreamId(2), 10, 0, false);
        assertEquals(new StreamScheduler.Candidate(new StreamId(3), 10), produce(s, MTU));
        s.setBytesRemaining(new StreamId(3), 10, 0, false);

        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 10), produce(s, MTU));
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 10), produce(s, MTU));
        assertEquals(new StreamScheduler.Candidate(new StreamId(3), 10), produce(s, MTU));

        assertNull(produce(s, MTU));
    }

    @Test
    void willRoundRobinOnlyWhenFinishedProducingChunk() {
        // Switches between two streams after every packet, but keeps producing from the same stream
        // when a packet contains of multiple fragments.
        var s = new StreamScheduler(MTU);
        s.setBytesRemaining(new StreamId(1), MTU, 0, false);
        s.setBytesRemaining(new StreamId(2), MTU, 0, false);
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), MTU), produce(s, MTU));
        s.setBytesRemaining(new StreamId(1), 3 * MTU, 0, false);
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), MTU), produce(s, MTU));
        s.setBytesRemaining(new StreamId(2), MTU, 0, false);
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), MTU), produce(s, MTU));
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), MTU), produce(s, MTU));
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), MTU), produce(s, MTU));
        s.setBytesRemaining(new StreamId(1), MTU, 0, false);
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), MTU), produce(s, MTU));
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), MTU), produce(s, MTU));
        assertNull(produce(s, MTU));
    }

    @Test
    void streamsCanBeMadeInactive() {
        // Deactivates a stream before it has finished producing all packets.
        var s = new StreamScheduler(MTU);
        s.setBytesRemaining(new StreamId(1), MTU, 0, false);
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), MTU), produce(s, MTU));
        s.setBytesRemaining(new StreamId(1), MTU, 0, false);
        s.setBytesRemaining(new StreamId(1), 0, 0, false);
        assertNull(produce(s, MTU));
    }

    @Test
    void singleStreamCanBeResumed() {
        // Deactivates a stream before it has finished producing all packets.
        var s = new StreamScheduler(MTU);
        s.setBytesRemaining(new StreamId(1), MTU, 0, false);
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), MTU), produce(s, MTU));
        s.setBytesRemaining(new StreamId(1), MTU, 0, false);
        s.setBytesRemaining(new StreamId(1), 0, 0, false);
        assertNull(produce(s, MTU));

        s.setBytesRemaining(new StreamId(1), MTU, 0, false);
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), MTU), produce(s, MTU));
        assertNull(produce(s, MTU));
    }

    @Test
    void willRoundRobinWithPausedStream() {
        // Iterates between streams, where one is suddenly paused and later resumed.
        var s = new StreamScheduler(MTU);
        s.setBytesRemaining(new StreamId(1), MTU, 0, false);
        s.setBytesRemaining(new StreamId(2), MTU, 0, false);

        assertEquals(new StreamScheduler.Candidate(new StreamId(1), MTU), produce(s, MTU));
        s.setBytesRemaining(new StreamId(1), MTU, 0, false);

        assertEquals(new StreamScheduler.Candidate(new StreamId(2), MTU), produce(s, MTU));
        s.setBytesRemaining(new StreamId(2), MTU, 0, false);

        // Stream 1 becomes paused suddenly.
        s.setBytesRemaining(new StreamId(1), 0, 0, false);

        assertEquals(new StreamScheduler.Candidate(new StreamId(2), MTU), produce(s, MTU));
        s.setBytesRemaining(new StreamId(2), MTU, 0, false);

        // Stream 1 is resumed.
        s.setBytesRemaining(new StreamId(1), MTU, 0, false);

        assertEquals(new StreamScheduler.Candidate(new StreamId(1), MTU), produce(s, MTU));
        s.setBytesRemaining(new StreamId(1), MTU, 0, false);

        assertEquals(new StreamScheduler.Candidate(new StreamId(2), MTU), produce(s, MTU));
    }

    @Test
    void willDistributeRoundRobinPacketsEvenlyTwoStreams() {
        // Verifies that packet counts are evenly distributed in round robin scheduling.
        var s = new StreamScheduler(MTU);

        var counts = sendPackets(
                s,
                new TestStreamConfig[]{new TestStreamConfig(1, 10), new TestStreamConfig(1, 10)},
                10);
        assertArrayEquals(new int[]{5, 5}, counts);
    }

    @Test
    void willDoFairQueuingWithSameSizeSamePriority() {
        var s = new StreamScheduler(MTU);
        s.setBytesRemaining(new StreamId(1), 30, 2, true);
        s.setBytesRemaining(new StreamId(2), 30, 2, true);

        // t=30
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 30), produce(s, MTU));
        s.setBytesRemaining(new StreamId(1), 30, 2, true);
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 30), produce(s, MTU));
        s.setBytesRemaining(new StreamId(2), 30, 2, true);
        // t=60
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 30), produce(s, MTU));
        s.setBytesRemaining(new StreamId(1), 30, 2, true);
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 30), produce(s, MTU));
        s.setBytesRemaining(new StreamId(2), 30, 2, true);
        // t=90 (end of both streams).
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 30), produce(s, MTU));
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 30), produce(s, MTU));

        assertNull(produce(s, MTU));
    }

    @Test
    void willDoFairQueuingWithLessProducedThanAvailable() {
        var s = new StreamScheduler(60);
        // S1, S2 adds a 120 byte message each; MTU=60, vt=[60, 60]
        s.setBytesRemaining(new StreamId(1), 60, 2, true);
        s.setBytesRemaining(new StreamId(2), 60, 2, true);

        // t=30: produce S1 0..30 of 120, new vt=[90, 60]
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 30), produce(s, 30));
        s.setBytesRemaining(new StreamId(1), 60, 2, true);

        // t=60: produces S2 0..30 of 120, new vt=[90, 120]
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 30), produce(s, 30));
        s.setBytesRemaining(new StreamId(2), 60, 2, true);

        // t=90: produces S1 30..60 of 120, new vt=[120, 120]
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 30), produce(s, 30));
        s.setBytesRemaining(new StreamId(1), 30, 2, true);

        // t=120: produces S1 60..90 of 120, new vt=[150, 120]
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 30), produce(s, 30));
        s.setBytesRemaining(new StreamId(1), 30, 2, true);

        // t=120: produces S2 30..60 of 120, new vt=[150, 180]
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 30), produce(s, 30));
        s.setBytesRemaining(new StreamId(2), 60, 2, true);

        // t=150: produces S1 90..120 of 120, new vt=[x, 180]
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 30), produce(s, 30));

        // t=180: produces S2 60..90 of 120, new vt=[x, 210]
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 30), produce(s, 30));
        s.setBytesRemaining(new StreamId(2), 30, 2, true);

        // t=210: produces S2 60..90 of 120, new vt=[x, x]
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 30), produce(s, 30));

        assertNull(produce(s, 30));
    }

    @Test
    void willDoFairQueuingWithSamePriority() {
        // Degrades to fair queuing with streams having identical priority.
        var s = new StreamScheduler(MTU);
        s.setBytesRemaining(new StreamId(1), 30, 2, true);
        s.setBytesRemaining(new StreamId(2), 70, 2, true);

        // t=30
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 30), produce(s, MTU));
        s.setBytesRemaining(new StreamId(1), 30, 2, true);
        // t=60
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 30), produce(s, MTU));
        s.setBytesRemaining(new StreamId(1), 30, 2, true);
        // t=70
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 70), produce(s, MTU));
        s.setBytesRemaining(new StreamId(2), 70, 2, true);
        // t=90
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 30), produce(s, MTU));
        // No more data on SID=1
        // t=140
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 70), produce(s, MTU));
        s.setBytesRemaining(new StreamId(2), 70, 2, true);
        // t=210
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 70), produce(s, MTU));
        // No more data on SID=2

        assertNull(produce(s, MTU));
    }

    @Test
    void willDoWeightedFairQueuingSameSizeDifferentPriority() {
        // Degrades to fair queuing with streams having identical priority. Sends 3 equally sized
        // messages each on SID=1,2,3.
        var s = new StreamScheduler(MTU);
        final var size = 4;
        // Priority 125 -> allowed to produce every 1000/125 ~= 80 time units.
        final int priority1 = 125;
        // Priority 200 -> allowed to produce every 1000/200 ~= 50 time units.
        final int priority2 = 200;
        // Priority 500 -> allowed to produce every 1000/500 ~= 20 time units.
        final int priority3 = 500;

        s.setBytesRemaining(new StreamId(1), size, priority1, true);
        s.setBytesRemaining(new StreamId(2), size, priority2, true);
        s.setBytesRemaining(new StreamId(3), size, priority3, true);

        // t=20
        assertEquals(new StreamScheduler.Candidate(new StreamId(3), size), produce(s, MTU));
        s.setBytesRemaining(new StreamId(3), size, priority3, true);
        // t=40
        assertEquals(new StreamScheduler.Candidate(new StreamId(3), size), produce(s, MTU));
        s.setBytesRemaining(new StreamId(3), size, priority3, true);
        // t=50
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), size), produce(s, MTU));
        s.setBytesRemaining(new StreamId(2), size, priority2, true);
        // t=60
        assertEquals(new StreamScheduler.Candidate(new StreamId(3), size), produce(s, MTU));
        // No more on SID=3
        // t=80
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), size), produce(s, MTU));
        s.setBytesRemaining(new StreamId(1), size, priority1, true);
        // t=100
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), size), produce(s, MTU));
        s.setBytesRemaining(new StreamId(2), size, priority2, true);
        // t=150
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), size), produce(s, MTU));
        // No more on SID=2
        // t=160
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), size), produce(s, MTU));
        s.setBytesRemaining(new StreamId(1), size, priority1, true);
        // t=240
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), size), produce(s, MTU));
        // No more on SID=1

        assertNull(produce(s, MTU));
    }

    @Test
    void willDoWeightedFairQueuingDifferentSizeAndPriority() {
        // Will do weighted fair queuing with three streams having different priority and sending
        // different payload sizes.
        var s = new StreamScheduler(MTU);
        // Priority 125 -> allowed to produce every 1000/125 ~= 80 time units.
        final int priority1 = 125;
        // Priority 200 -> allowed to produce every 1000/200 ~= 50 time units.
        final int priority2 = 200;
        // Priority 500 -> allowed to produce every 1000/500 ~= 20 time units.
        final int priority3 = 500;

        // Expire at 50*80=4000 vs 50*50=2500 vs 20*20=400
        s.setBytesRemaining(new StreamId(1), 50, priority1, true);
        s.setBytesRemaining(new StreamId(2), 50, priority2, true);
        s.setBytesRemaining(new StreamId(3), 20, priority3, true);

        // t=400
        assertEquals(new StreamScheduler.Candidate(new StreamId(3), 20), produce(s, MTU));
        // Expires at t=400+50*20=1400
        s.setBytesRemaining(new StreamId(3), 50, priority3, true);
        // t=1400
        assertEquals(new StreamScheduler.Candidate(new StreamId(3), 50), produce(s, MTU));
        // Expires at t=1400+70*20=2800
        s.setBytesRemaining(new StreamId(3), 70, priority3, true);
        // t=2500
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 50), produce(s, MTU));
        // Expires at t=2500+70*50=6000
        s.setBytesRemaining(new StreamId(2), 70, priority2, true);
        // t=2800
        assertEquals(new StreamScheduler.Candidate(new StreamId(3), 70), produce(s, MTU));
        // No more on SID=3
        // t=4000
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 50), produce(s, MTU));
        // Expires at t=4000+20*80=5600
        s.setBytesRemaining(new StreamId(1), 20, priority1, true);
        // t=5600
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 20), produce(s, MTU));
        // Expires at t=5600+70*80=11200
        s.setBytesRemaining(new StreamId(1), 70, priority1, true);
        // t=6000
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 70), produce(s, MTU));
        // Expires at t=6000+20*50=7000
        s.setBytesRemaining(new StreamId(2), 20, priority2, true);
        // t=7000
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 20), produce(s, MTU));
        // No more on SID=2
        // t=11200
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 70), produce(s, MTU));
        // No more on SID=1

        assertNull(produce(s, MTU));
    }

    @Test
    void willDistributeWfqPacketsInTwoStreamsByPriority() {
        // A simple test with two streams of different priority, but sending packets of identical
        // size. Verifies that the ratio of sent packets represent their priority.
        var s = new StreamScheduler(MTU);

        var counts = sendPackets(
                s,
                new TestStreamConfig[]{new TestStreamConfig(100, 10), new TestStreamConfig(200, 10)},
                15);
        assertArrayEquals(new int[]{5, 10}, counts);
    }

    @Test
    void willDistributeWfqPacketsInFourStreamsByPriority() {
        // Same as `will_distribute_wfq_packets_in_two_streams_by_priority` but with more streams.
        var s = new StreamScheduler(MTU);

        var counts = sendPackets(
                s,
                new TestStreamConfig[]{
                        new TestStreamConfig(100, 10),
                        new TestStreamConfig(200, 10),
                        new TestStreamConfig(300, 10),
                        new TestStreamConfig(400, 10),
                },
                50);
        assertArrayEquals(new int[]{5, 10, 15, 20}, counts);
    }

    @Test
    void willDistributeFromTwoStreamsFairly() {
        // A simple test with two streams of different priority, but sending packets of different
        // size. Verifies that the ratio of total packet payload represent their priority. In this
        // example
        //
        // * stream1 has priority 100 and sends packets of size 8, and
        // * stream2 has priority 400 and sends packets of size 4.
        //
        // With round robin, stream1 would get twice as many payload bytes on the wire as stream2,
        // but with WFQ and a 4x priority increase, stream2 should 4x as many payload bytes on the
        // wire. That translates to stream2 getting 8x as many packets on the wire as they are half
        // as large.
        var s = new StreamScheduler(MTU);

        var counts = sendPackets(
                s,
                new TestStreamConfig[]{new TestStreamConfig(100, 8), new TestStreamConfig(400, 4)},
                90);
        assertArrayEquals(new int[]{10, 80}, counts);
    }

    @Test
    void willDistributeFromFourStreamsFairly() {
        // Same as `will_distribute_from_four_streams_fairly` but more complicated.
        var s = new StreamScheduler(MTU);

        var counts = sendPackets(
                s,
                new TestStreamConfig[]{
                        new TestStreamConfig(100, 10),
                        new TestStreamConfig(200, 10),
                        new TestStreamConfig(200, 20),
                        new TestStreamConfig(400, 30),
                },
                80);

        // 15 packets * 10 bytes = 150 bytes at priority 100.
        // 30 packets * 10 bytes = 300 bytes at priority 200.
        // 15 packets * 20 bytes = 300 bytes at priority 200.
        // 20 packets * 30 bytes = 600 bytes at priority 400.
        assertArrayEquals(new int[]{15, 30, 15, 20}, counts);
    }

    @Test
    void sendLargeMessageWithSmallMtu() {
        // Sending large messages with small MTU will fragment the messages and produce a first
        // fragment not larger than the MTU, and will then not first send from the stream with the
        // smallest message, as their first fragment will be equally small for both streams. See
        // `test_send_large_message_with_large_mtu` for the same test, but with a larger MTU.
        var s = new StreamScheduler(/* maxPayloadBytes */ 100);

        s.setBytesRemaining(new StreamId(1), 100, 1, true);
        s.setBytesRemaining(new StreamId(2), 100, 1, true);

        // t=100
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 100), produce(s, MTU));
        s.setBytesRemaining(new StreamId(1), 100, 1, true);
        // t=100
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 100), produce(s, MTU));
        s.setBytesRemaining(new StreamId(2), 50, 1, true);
        // t=150
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 50), produce(s, MTU));
        // No more on SID=2
        // t=200
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 100), produce(s, MTU));
        // No more on SID=1

        assertNull(produce(s, MTU));
    }

    @Test
    void sendLargeMessageWithLargeMtu() {
        // Sending large messages with large MTU will not fragment messages and will send the
        // message first from the stream that has the smallest message.
        var s = new StreamScheduler(/* maxPayloadBytes */ 200);

        s.setBytesRemaining(new StreamId(1), 200, 1, true);
        s.setBytesRemaining(new StreamId(2), 150, 1, true);

        // t=150
        assertEquals(new StreamScheduler.Candidate(new StreamId(2), 150), produce(s, MTU));
        // No more on SID=2
        // t=200
        assertEquals(new StreamScheduler.Candidate(new StreamId(1), 200), produce(s, MTU));
        // No more on SID=1

        assertNull(produce(s, MTU));
    }

    @Test
    void weighsStreamsOnMessageBoundariesWithoutInterleaving() {
        // Without message interleaving a stream's priority still weighs its share, while every
        // message is produced in full before another stream is proposed.
        var s = new StreamScheduler(MTU);
        var high = new StreamId(1);
        var low = new StreamId(2);
        s.setBytesRemaining(high, 3 * MTU, 1024, false);
        s.setBytesRemaining(low, 3 * MTU, 256, false);
        var remaining = new int[]{3 * MTU, 3 * MTU, 3 * MTU};
        var messages = new int[3];
        StreamId current = null;
        while (messages[1] < 40) {
            var c = Objects.requireNonNull(produce(s, MTU));
            var id = c.streamId().value();
            if (current != null) {
                assertEquals(current, c.streamId(), "a message was interrupted by another stream");
            }
            remaining[id] -= c.bytes();
            if (remaining[id] == 0) {
                messages[id]++;
                remaining[id] = 3 * MTU;
                current = null;
                s.setBytesRemaining(c.streamId(), 3 * MTU, id == 1 ? 1024 : 256, false);
            } else {
                current = c.streamId();
                s.setBytesRemaining(c.streamId(), remaining[id], id == 1 ? 1024 : 256, false);
            }
        }
        assertTrue(messages[2] >= 9 && messages[2] <= 11, "low priority messages: " + messages[2]);
    }
}
