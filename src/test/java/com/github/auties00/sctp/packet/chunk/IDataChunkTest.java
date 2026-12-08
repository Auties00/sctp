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
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.DataFragment;

class IDataChunkTest {
    @Test
    void atBeginningFromCapture() throws ChunkParseException {
        // I_DATA chunk(ordered, first segment, TSN: 2487901653, SID: 1, MID: 0,
        //   payload length: 1180 bytes)
        //     Chunk type: I_DATA (64)
        //     Chunk flags: 0x02
        //     Chunk length: 1200
        //     Transmission sequence number: 2487901653
        //     Stream identifier: 0x0001
        //     Reserved: 0
        //     Message identifier: 0
        //     Payload protocol identifier: WebRTC Binary (53)
        //     Reassembled Message in frame: 39
        final byte[] bytes = {
                0x40, 0x02, 0x00, 0x15, (byte) 0x94, 0x4a, 0x5d, (byte) 0xd5, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x00, 0x00, 0x00, 0x35, 0x01, 0x00, 0x00, 0x00,
        };
        var c = IDataChunk.parse(RawChunk.fromBytes(bytes, 0).chunk());
        assertEquals(new TransmissionSequenceNumber((int) 2487901653L), c.tsn());
        assertEquals(StreamKey.ordered(new StreamId(1)), c.data().streamKey());
        assertEquals(new MessageId(0), c.data().mid());
        assertEquals(new PayloadProtocolId(53), c.data().ppid());
        assertEquals(new FragmentSequenceNumber(0), c.data().fsn());
        assertTrue(c.data().isBeginning());
        assertFalse(c.data().isEnd());
        assertFalse(c.immediateAck());
        assertArrayEquals(new byte[]{1}, c.data().payload());
    }

    @Test
    void atBeginningSerializeAndDeserialize() throws ChunkParseException {
        var data = new DataFragment(
                StreamKey.ordered(new StreamId(456)),
                new StreamSequenceNumber(0),
                new MessageId(789),
                new FragmentSequenceNumber(0),
                new PayloadProtocolId(9090),
                new byte[]{1, 2, 3, 4, 5},
                true,
                false);
        var chunk = new IDataChunk(new TransmissionSequenceNumber(123), data, true);
        var serialized = new byte[chunk.serializedSize()];
        chunk.serializeTo(serialized, 0);

        var deserialized = IDataChunk.parse(RawChunk.fromBytes(serialized, 0).chunk());
        assertEquals(new TransmissionSequenceNumber(123), deserialized.tsn());
        assertEquals(StreamKey.ordered(new StreamId(456)), deserialized.data().streamKey());
        assertEquals(new MessageId(789), deserialized.data().mid());
        assertEquals(new PayloadProtocolId(9090), deserialized.data().ppid());
        assertArrayEquals(new byte[]{1, 2, 3, 4, 5}, deserialized.data().payload());
        assertTrue(deserialized.immediateAck());

        assertEquals(
                "I-DATA, type=ordered::first, tsn=123, mid=456, ssn=789, ppid=9090, length=5",
                deserialized.toString());
    }

    @Test
    void inMiddleFromCapture() throws ChunkParseException {
        // I_DATA chunk(ordered, last segment, TSN: 2487901706, SID: 3, MID: 1,
        //   FSN: 8, payload length: 560 bytes)
        //     Chunk type: I_DATA (64)
        //     Chunk flags: 0x01
        //     Chunk length: 580
        //     Transmission sequence number: 2487901706
        //     Stream identifier: 0x0003
        //     Reserved: 0
        //     Message identifier: 1
        //     Fragment sequence number: 8
        //     Reassembled SCTP Fragments (10000 bytes, 9 fragments):
        final byte[] bytes = {
                0x40, 0x01, 0x00, 0x15, (byte) 0x94, 0x4a, 0x5e, 0x0a, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x01, 0x00, 0x00, 0x00, 0x08, 0x01, 0x00, 0x00, 0x00,
        };
        var c = IDataChunk.parse(RawChunk.fromBytes(bytes, 0).chunk());
        assertEquals(new TransmissionSequenceNumber((int) 2487901706L), c.tsn());
        assertEquals(StreamKey.ordered(new StreamId(3)), c.data().streamKey());
        assertEquals(new MessageId(1), c.data().mid());
        assertEquals(new PayloadProtocolId(0), c.data().ppid());
        assertEquals(new FragmentSequenceNumber(8), c.data().fsn());
        assertFalse(c.data().isBeginning());
        assertTrue(c.data().isEnd());
        assertFalse(c.immediateAck());
        assertArrayEquals(new byte[]{1}, c.data().payload());
    }

    @Test
    void inMiddleSerializeAndDeserialize() throws ChunkParseException {
        var data = new DataFragment(
                StreamKey.ordered(new StreamId(456)),
                new StreamSequenceNumber(0),
                new MessageId(789),
                new FragmentSequenceNumber(10),
                new PayloadProtocolId(0),
                new byte[]{1, 2, 3, 4, 5},
                false,
                false);
        var chunk = new IDataChunk(new TransmissionSequenceNumber(123), data, false);
        var serialized = new byte[chunk.serializedSize()];
        chunk.serializeTo(serialized, 0);

        var deserialized = IDataChunk.parse(RawChunk.fromBytes(serialized, 0).chunk());
        assertEquals(new TransmissionSequenceNumber(123), deserialized.tsn());
        assertEquals(StreamKey.ordered(new StreamId(456)), deserialized.data().streamKey());
        assertEquals(new MessageId(789), deserialized.data().mid());
        assertEquals(new PayloadProtocolId(0), deserialized.data().ppid());
        assertEquals(new FragmentSequenceNumber(10), deserialized.data().fsn());
        assertArrayEquals(new byte[]{1, 2, 3, 4, 5}, deserialized.data().payload());
        assertFalse(deserialized.immediateAck());

        assertEquals(
                "I-DATA, type=ordered::middle, tsn=123, mid=456, ssn=789, ppid=0, length=5",
                deserialized.toString());
    }
}
