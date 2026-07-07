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

package com.github.auties00.sctp.packet.chunk;

import com.github.auties00.sctp.packet.ChunkParseException;

/**
 * Shutdown Complete (SHUTDOWN COMPLETE) chunk
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.13">RFC 9260, section
 * 3.3.13</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |   Type = 14   |  Reserved   |T|          Length = 4           |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param tagReflected the T-bit, indicating that the sender had no Transmission Control Block and
 *                     reflected the verification tag of the received packet
 */
public record ShutdownCompleteChunk(boolean tagReflected) implements Chunk {
    /**
     * The chunk type of this chunk.
     */
    public static final int TYPE = 14;

    /**
     * Parses a raw chunk into this type.
     *
     * @param raw the raw chunk to parse
     * @return the parsed chunk
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw chunk has a different type, or with kind
     *                             {@link ChunkParseException.Kind#INVALID_LENGTH} if the chunk
     *                             value is not empty
     */
    public static ShutdownCompleteChunk parse(RawChunk raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        if (raw.valueLength() != 0) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }
        return new ShutdownCompleteChunk((raw.flags() & 0x01) != 0);
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var flags = tagReflected ? 1 : 0;
        Chunk.writeChunkHeader(TYPE, flags, valueSize(), output, offset);
    }

    @Override
    public int valueSize() {
        return 0;
    }

    /**
     * Returns the display string of this chunk.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "SHUTDOWN-COMPLETE, tag_reflected=" + tagReflected;
    }
}
