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
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.Wire;

import java.util.ArrayList;
import java.util.List;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.SkippedStream;

/**
 * I-FORWARD-TSN chunk
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc8260#section-2.3.1">RFC 8260, section
 * 2.3.1</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |   Type = 194  | Flags = 0x00  |      Length = Variable        |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                       New Cumulative TSN                      |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |       Stream Identifier       |          Reserved           |U|
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                       Message Identifier                      |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * \                                                               \
 * /                                                               /
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |       Stream Identifier       |          Reserved           |U|
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                       Message Identifier                      |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param newCumulativeTsn the New Cumulative TSN
 * @param skippedStreams   the skipped streams
 */
public record IForwardTsnChunk(TransmissionSequenceNumber newCumulativeTsn,
                               List<SkippedStream.IForwardTsn> skippedStreams) implements Chunk {
    /**
     * The chunk type of this chunk.
     */
    public static final int TYPE = 194;

    /**
     * Parses a raw chunk into this type.
     *
     * @param raw the raw chunk to parse
     * @return the parsed chunk
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw chunk is not an I-FORWARD-TSN chunk, or with kind
     *                             {@link ChunkParseException.Kind#INVALID_LENGTH} if the value is
     *                             shorter than four bytes or the part after the New Cumulative TSN
     *                             is not a multiple of eight bytes long
     */
    public static IForwardTsnChunk parse(RawChunk raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        var valueLength = raw.valueLength();
        if (valueLength < 4 || (valueLength - 4) % 8 != 0) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        var newCumulativeTsn = new TransmissionSequenceNumber(raw.readU32(0));

        var skippedStreams = new ArrayList<SkippedStream.IForwardTsn>((valueLength - 4) / 8);
        for (var offset = 4; offset + 8 <= valueLength; offset += 8) {
            var streamId = new StreamId(raw.readU16(offset));
            var isUnordered = (raw.readU8(offset + 3) & 1) != 0;
            var mid = new MessageId(raw.readU32(offset + 4));
            skippedStreams.add(
                    new SkippedStream.IForwardTsn(new StreamKey(isUnordered, streamId), mid));
        }

        return new IForwardTsnChunk(newCumulativeTsn, skippedStreams);
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Chunk.writeChunkHeader(TYPE, 0, valueSize(), output, offset);
        Wire.writeU32(output, valueOffset, newCumulativeTsn.value());

        var streamOffset = valueOffset + 4;
        for (var skipped : skippedStreams) {
            var streamKey = skipped.streamKey();
            Wire.writeU16(output, streamOffset, streamKey.id().value());
            output[streamOffset + 2] = 0;
            output[streamOffset + 3] = (byte) (streamKey.isUnordered() ? 1 : 0);
            Wire.writeU32(output, streamOffset + 4, skipped.mid().value());
            streamOffset += 8;
        }
    }

    @Override
    public int valueSize() {
        return 4 + skippedStreams.size() * 8;
    }

    /**
     * Returns the display string of this chunk.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "I-FORWARD-TSN, new_cumulative_tsn=" + newCumulativeTsn;
    }
}
