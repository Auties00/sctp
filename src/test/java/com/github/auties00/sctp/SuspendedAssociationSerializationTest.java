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

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * Unit tests for the {@link SuspendedAssociation} serialized form: the whole record tree is
 * {@link java.io.Serializable}, so a Java-to-Java transfer needs no custom codec, and record
 * deserialization re-runs the canonical constructors (preserving the defensive immutable copies
 * of the stream lists).
 */
class SuspendedAssociationSerializationTest {
    @Test
    void serializationRoundTripPreservesEveryComponent() throws Exception {
        // Record which path the test JVM loaded the library on: a named module means surefire
        // ran it on the module path, an unnamed module means the classpath
        System.out.println("SuspendedAssociation loaded in module: "
                + SuspendedAssociation.class.getModule()
                + " (named: " + SuspendedAssociation.class.getModule().isNamed() + ")");

        var original = fullyPopulated();

        var sink = new ByteArrayOutputStream();
        try (var output = new ObjectOutputStream(sink)) {
            output.writeObject(original);
        }
        SuspendedAssociation copy;
        try (var input = new ObjectInputStream(new ByteArrayInputStream(sink.toByteArray()))) {
            copy = assertInstanceOf(SuspendedAssociation.class, input.readObject());
        }

        assertEquals(original.socketState(), copy.socketState());
        assertEquals(original.myVerificationTag(), copy.myVerificationTag());
        assertEquals(original.myInitialTsn(), copy.myInitialTsn());
        assertEquals(original.peerVerificationTag(), copy.peerVerificationTag());
        assertEquals(original.peerInitialTsn(), copy.peerInitialTsn());
        assertEquals(original.tieTag(), copy.tieTag());

        var capabilities = copy.capabilities();
        assertEquals(original.capabilities().partialReliability(), capabilities.partialReliability());
        assertEquals(original.capabilities().messageInterleaving(), capabilities.messageInterleaving());
        assertEquals(original.capabilities().reconfig(), capabilities.reconfig());
        assertEquals(original.capabilities().zeroChecksum(), capabilities.zeroChecksum());
        assertEquals(original.capabilities().negotiatedMaximumIncomingStreams(),
                capabilities.negotiatedMaximumIncomingStreams());
        assertEquals(original.capabilities().negotiatedMaximumOutgoingStreams(),
                capabilities.negotiatedMaximumOutgoingStreams());

        var transmission = copy.transmission();
        assertEquals(original.transmission().nextTsn(), transmission.nextTsn());
        assertEquals(original.transmission().nextResetReqSn(), transmission.nextResetReqSn());
        assertEquals(original.transmission().cwnd(), transmission.cwnd());
        assertEquals(original.transmission().advertisedReceiverWindow(),
                transmission.advertisedReceiverWindow());
        assertEquals(original.transmission().ssthresh(), transmission.ssthresh());
        assertEquals(original.transmission().partialBytesAcked(), transmission.partialBytesAcked());
        assertEquals(original.transmission().streams().size(), transmission.streams().size());
        for (var i = 0; i < original.transmission().streams().size(); i++) {
            var expected = original.transmission().streams().get(i);
            var actual = transmission.streams().get(i);
            assertEquals(expected.id(), actual.id());
            assertEquals(expected.nextSsn(), actual.nextSsn());
            assertEquals(expected.nextUnorderedMid(), actual.nextUnorderedMid());
            assertEquals(expected.nextOrderedMid(), actual.nextOrderedMid());
            assertEquals(expected.priority(), actual.priority());
        }

        var receive = copy.receive();
        assertEquals(original.receive().seenPacket(), receive.seenPacket());
        assertEquals(original.receive().lastCumulativeAckedTsn(), receive.lastCumulativeAckedTsn());
        assertEquals(original.receive().lastAssembledTsn(), receive.lastAssembledTsn());
        assertEquals(original.receive().lastCompletedDeferredResetReqSn(),
                receive.lastCompletedDeferredResetReqSn());
        assertEquals(original.receive().lastCompletedResetReqSn(), receive.lastCompletedResetReqSn());
        assertEquals(original.receive().orderedStreams().size(), receive.orderedStreams().size());
        for (var i = 0; i < original.receive().orderedStreams().size(); i++) {
            var expected = original.receive().orderedStreams().get(i);
            var actual = receive.orderedStreams().get(i);
            assertEquals(expected.id(), actual.id());
            assertEquals(expected.nextSsn(), actual.nextSsn());
        }
        assertEquals(original.receive().unorderedStreams().size(), receive.unorderedStreams().size());
        for (var i = 0; i < original.receive().unorderedStreams().size(); i++) {
            assertEquals(original.receive().unorderedStreams().get(i).id(),
                    receive.unorderedStreams().get(i).id());
        }

        // Records have componentwise value equality: the whole trees must compare equal too
        assertEquals(original, copy);
    }

    /**
     * Builds a snapshot with every component populated: both list-bearing records carry
     * multiple entries and the unsigned fields exercise their extreme raw values.
     */
    private static SuspendedAssociation fullyPopulated() {
        return new SuspendedAssociation(
                SuspendedAssociation.State.CONNECTED,
                0xFFFF_FFFFL,
                1,
                0x8000_0000L,
                2,
                -1, // tieTag holds raw unsigned 64-bit bits
                new SuspendedAssociation.Capabilities(true, true, true, true, 0xFFFF, 1024),
                new SuspendedAssociation.Transmission(
                        3, 4, 5, 6, 7, 8,
                        List.of(
                                new SuspendedAssociation.OutgoingStream(1, 2, 3, 4, 5),
                                new SuspendedAssociation.OutgoingStream(6, 7, 8, 9, 10))),
                new SuspendedAssociation.Receive(
                        true, 9, 10, 11, 12,
                        List.of(
                                new SuspendedAssociation.OrderedStream(1, 2),
                                new SuspendedAssociation.OrderedStream(3, 4)),
                        List.of(
                                new SuspendedAssociation.UnorderedStream(5),
                                new SuspendedAssociation.UnorderedStream(6))));
    }
}
