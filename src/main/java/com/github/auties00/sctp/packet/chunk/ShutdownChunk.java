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

import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.Wire;
import com.github.auties00.sctp.packet.ChunkParseException;

/**
 * Shutdown (SHUTDOWN) chunk
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.8">RFC 9260, section
 * 3.3.8</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |   Type = 7    |  Chunk Flags  |          Length = 8           |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                      Cumulative TSN Ack                       |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param cumulativeTsnAck the cumulative TSN ack
 */
public record ShutdownChunk(TransmissionSequenceNumber cumulativeTsnAck) implements Chunk {
    /**
     * The chunk type of this chunk.
     */
    public static final int TYPE = 7;

    /**
     * Parses a raw chunk into this type.
     *
     * @param raw the raw chunk to parse
     * @return the parsed chunk
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw chunk has a different type, or with kind
     *                             {@link ChunkParseException.Kind#INVALID_LENGTH} if the chunk
     *                             value is not exactly four bytes
     */
    public static ShutdownChunk parse(RawChunk raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        if (raw.valueLength() != 4) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        return new ShutdownChunk(new TransmissionSequenceNumber(raw.readU32(0)));
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Chunk.writeChunkHeader(TYPE, 0, valueSize(), output, offset);
        Wire.writeU32(output, valueOffset, cumulativeTsnAck.value());
    }

    @Override
    public int valueSize() {
        return 4;
    }

    /**
     * Returns the display string of this chunk.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "SHUTDOWN cumulative_tsn_ack=" + cumulativeTsnAck;
    }
}
