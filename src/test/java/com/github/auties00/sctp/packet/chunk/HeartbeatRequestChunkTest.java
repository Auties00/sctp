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

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.parameter.HeartbeatInfoParameter;
import com.github.auties00.sctp.packet.parameter.Parameter;

class HeartbeatRequestChunkTest {
    @Test
    void fromCapture() throws ChunkParseException {
        // HEARTBEAT chunk (Information: 40 bytes)
        //     Chunk type: HEARTBEAT (4)
        //     Chunk flags: 0x00
        //     Chunk length: 44
        //     Heartbeat info parameter (Information: 36 bytes)
        //         Parameter type: Heartbeat info (0x0001)
        //         Parameter length: 40
        //         Heartbeat information: ad2436603726070000000000000000007b10000001…
        var bytes = new byte[]{
                0x04, 0x00, 0x00, 0x2c, 0x00, 0x01, 0x00, 0x28, (byte) 0xad, 0x24, 0x36, 0x60, 0x37, 0x26,
                0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x7b, 0x10, 0x00, 0x00,
                0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00,
        };
        var chunk = HeartbeatRequestChunk.parse(RawChunk.fromBytes(bytes, 0).chunk());
        assertEquals(1, chunk.parameters().size());

        var heartbeatInfoBytes = new byte[]{
                (byte) 0xad, 0x24, 0x36, 0x60, 0x37, 0x26, 0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x7b, 0x10, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        };

        var info = assertInstanceOf(HeartbeatInfoParameter.class, chunk.parameters().get(0));
        assertArrayEquals(heartbeatInfoBytes, info.info());
    }

    @Test
    void serializeAndDeserialize() throws ChunkParseException {
        var info = new byte[]{1, 2, 3, 4};

        var chunk = new HeartbeatRequestChunk(List.of(new HeartbeatInfoParameter(info)));

        var serialized = new byte[chunk.serializedSize()];
        chunk.serializeTo(serialized, 0);
        var deserialized = HeartbeatRequestChunk.parse(RawChunk.fromBytes(serialized, 0).chunk());

        var parsed = assertInstanceOf(HeartbeatInfoParameter.class, deserialized.parameters().get(0));
        assertArrayEquals(info, parsed.info());
    }
}
