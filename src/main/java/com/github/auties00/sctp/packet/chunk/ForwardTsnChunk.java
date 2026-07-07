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

import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.Wire;

import java.util.ArrayList;
import java.util.List;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.SkippedStream;

/**
 * Forward TSN chunk
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc3758#section-3.2">RFC 3758, section
 * 3.2</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |   Type = 192  |  Flags = 0x00 |        Length = Variable      |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                      New Cumulative TSN                       |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |         Stream-1              |       Stream Sequence-1       |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * \                                                               /
 * /                                                               \
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |         Stream-N              |       Stream Sequence-N       |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param newCumulativeTsn the New Cumulative TSN
 * @param skippedStreams   the skipped streams
 */
public record ForwardTsnChunk(TransmissionSequenceNumber newCumulativeTsn,
                              List<SkippedStream.ForwardTsn> skippedStreams) implements Chunk {
    /**
     * The chunk type of this chunk.
     */
    public static final int TYPE = 192;

    /**
     * Parses a raw chunk into this type.
     *
     * @param raw the raw chunk to parse
     * @return the parsed chunk
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw chunk is not a FORWARD-TSN chunk, or with kind
     *                             {@link ChunkParseException.Kind#INVALID_LENGTH} if the value is
     *                             shorter than four bytes or not a multiple of four bytes long
     */
    public static ForwardTsnChunk parse(RawChunk raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        var valueLength = raw.valueLength();
        if (valueLength < 4 || valueLength % 4 != 0) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        var newCumulativeTsn = new TransmissionSequenceNumber(raw.readU32(0));

        var skippedStreams = new ArrayList<SkippedStream.ForwardTsn>((valueLength - 4) / 4);
        for (var offset = 4; offset + 4 <= valueLength; offset += 4) {
            var streamId = new StreamId(raw.readU16(offset));
            var ssn = new StreamSequenceNumber(raw.readU16(offset + 2));
            skippedStreams.add(new SkippedStream.ForwardTsn(streamId, ssn));
        }

        return new ForwardTsnChunk(newCumulativeTsn, skippedStreams);
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Chunk.writeChunkHeader(TYPE, 0, valueSize(), output, offset);
        Wire.writeU32(output, valueOffset, newCumulativeTsn.value());

        var streamOffset = valueOffset + 4;
        for (var skipped : skippedStreams) {
            Wire.writeU16(output, streamOffset, skipped.streamId().value());
            Wire.writeU16(output, streamOffset + 2, skipped.ssn().value());
            streamOffset += 4;
        }
    }

    @Override
    public int valueSize() {
        return 4 + skippedStreams.size() * 4;
    }

    /**
     * Returns the display string of this chunk.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "FORWARD-TSN, new_cumulative_tsn=" + newCumulativeTsn;
    }
}
