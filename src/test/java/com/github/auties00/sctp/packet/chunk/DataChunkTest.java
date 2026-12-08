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
// Ported to Java from dcsctp (https://github.com/webrtc/dcsctp)

package com.github.auties00.sctp.packet.chunk;

import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.sequence.FragmentSequenceNumber;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.DataFragment;

class DataChunkTest {
    @Test
    void fromCapture() throws ChunkParseException {
        // DATA chunk(ordered, complete segment, TSN: 1426601532, SID: 2, SSN: 1,
        //   PPID: 53, payload length: 4 bytes)
        //     Chunk type: DATA (0)
        //     Chunk flags: 0x03
        //     Chunk length: 20
        //     Transmission sequence number: 1426601532
        //     Stream identifier: 0x0002
        //     Stream sequence number: 1
        //     Payload protocol identifier: WebRTC Binary (53)
        final byte[] bytes = {
                0x00, 0x03, 0x00, 0x14, 0x55, 0x08, 0x36, 0x3c, 0x00, 0x02, 0x00, 0x01, 0x00, 0x00,
                0x00, 0x35, 0x00, 0x01, 0x02, 0x03,
        };
        var c = DataChunk.parse(RawChunk.fromBytes(bytes, 0).chunk());
        assertEquals(new TransmissionSequenceNumber(1426601532), c.tsn());
        assertEquals(StreamKey.ordered(new StreamId(2)), c.data().streamKey());
        assertEquals(new StreamSequenceNumber(1), c.data().ssn());
        assertEquals(new PayloadProtocolId(53), c.data().ppid());
        assertTrue(c.data().isBeginning());
        assertTrue(c.data().isEnd());
        assertFalse(c.immediateAck());
        assertArrayEquals(new byte[]{0, 1, 2, 3}, c.data().payload());
    }

    @Test
    void serializeAndDeserialize() throws ChunkParseException {
        var data = new DataFragment(
                StreamKey.ordered(new StreamId(456)),
                new StreamSequenceNumber(789),
                new MessageId(0),
                new FragmentSequenceNumber(0),
                new PayloadProtocolId(9090),
                new byte[]{1, 2, 3, 4, 5},
                false,
                false);
        var chunk = new DataChunk(new TransmissionSequenceNumber(123), data, true);
        var serialized = new byte[chunk.serializedSize()];
        chunk.serializeTo(serialized, 0);

        var deserialized = DataChunk.parse(RawChunk.fromBytes(serialized, 0).chunk());
        assertEquals(new TransmissionSequenceNumber(123), deserialized.tsn());
        assertEquals(StreamKey.ordered(new StreamId(456)), deserialized.data().streamKey());
        assertEquals(new StreamSequenceNumber(789), deserialized.data().ssn());
        assertEquals(new PayloadProtocolId(9090), deserialized.data().ppid());
        assertArrayEquals(new byte[]{1, 2, 3, 4, 5}, deserialized.data().payload());
        assertTrue(deserialized.immediateAck());

        assertEquals(
                "DATA, type=ordered::middle, tsn=123, sid=456, ssn=789, ppid=9090, length=5",
                deserialized.toString());
    }

    /**
     * Serializes a DATA chunk of {@code length} bytes of user data at {@code offset} of a packet
     * of {@code packetLength} bytes.
     */
    private static byte[] packetWithChunk(int packetLength, int offset, int length) {
        var payload = new byte[length];
        for (var i = 0; i < length; i++) {
            payload[i] = (byte) i;
        }
        var chunk = new DataChunk(new TransmissionSequenceNumber(7), new DataFragment(
                StreamKey.ordered(new StreamId(1)), new StreamSequenceNumber(0), new MessageId(0),
                new FragmentSequenceNumber(0), new PayloadProtocolId(53), payload, true, true));
        var packet = new byte[packetLength];
        chunk.serializeTo(packet, offset);
        return packet;
    }

    @Test
    void ownedPacketIsReferenced() throws ChunkParseException {
        var packet = packetWithChunk(12 + 16 + 1000, 12, 1000);
        var data = DataChunk.parse(RawChunk.fromBytes(packet, 12, true).chunk()).data();
        assertSame(packet, data.payload(), "the user data of an owned packet is not copied");
        assertEquals(12 + 16, data.payloadOffset());
        assertEquals(1000, data.payloadLength());
        for (var i = 0; i < 1000; i++) {
            assertEquals((byte) i, data.payloadBytes()[i]);
        }
    }

    @Test
    void lentPacketIsCopied() throws ChunkParseException {
        var packet = packetWithChunk(12 + 16 + 1000, 12, 1000);
        var data = DataChunk.parse(RawChunk.fromBytes(packet, 12).chunk()).data();
        assertNotSame(packet, data.payload(), "a packet the caller may reuse is copied");
        assertEquals(0, data.payloadOffset());
        assertEquals(1000, data.payload().length);
    }

    @Test
    void smallChunkOfLargeOwnedPacketIsCopied() throws ChunkParseException {
        var packet = packetWithChunk(1200, 12, 10);
        var data = DataChunk.parse(RawChunk.fromBytes(packet, 12, true).chunk()).data();
        assertNotSame(packet, data.payload(), "a small chunk does not pin its whole datagram");
        assertEquals(10, data.payload().length);
    }
}
