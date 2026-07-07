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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.cause.ProtocolViolationErrorCause;
import com.github.auties00.sctp.packet.cause.UserInitiatedAbortErrorCause;

class AbortChunkTest {
    @Test
    void initFromCapture() throws ChunkParseException {
        // ABORT chunk
        //     Chunk type: ABORT (6)
        //     Chunk flags: 0x00
        //     Chunk length: 8
        //     User initiated ABORT cause
        var bytes = new byte[]{0x06, 0x00, 0x00, 0x08, 0x00, 0x0c, 0x00, 0x04};
        var abort = AbortChunk.parse(RawChunk.fromBytes(bytes, 0).chunk());
        assertEquals(1, abort.errorCauses().size());
        var cause = assertInstanceOf(UserInitiatedAbortErrorCause.class, abort.errorCauses().get(0));
        assertTrue(cause.reason().isEmpty());
    }

    @Test
    void serializeAndDeserialize() throws ChunkParseException {
        var chunk = new AbortChunk(true, List.of(new ProtocolViolationErrorCause("Invalid foo")));

        var serialized = new byte[chunk.serializedSize()];
        chunk.serializeTo(serialized, 0);
        var deserialized = AbortChunk.parse(RawChunk.fromBytes(serialized, 0).chunk());
        assertTrue(deserialized.tagReflected());
    }
}
