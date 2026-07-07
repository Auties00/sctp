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

import java.util.ArrayList;
import java.util.List;
import com.github.auties00.sctp.packet.ChunkParseException;

/**
 * Selective Acknowledgement (SACK) chunk
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.4">RFC 9260, section
 * 3.3.4</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |   Type = 3    |  Chunk Flags  |         Chunk Length          |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                      Cumulative TSN Ack                       |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |          Advertised Receiver Window Credit (a_rwnd)           |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * | Number of Gap Ack Blocks = N  |  Number of Duplicate TSNs = M |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |    Gap Ack Block #1 Start     |     Gap Ack Block #1 End      |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * /                                                               /
 * \                              ...                              \
 * /                                                               /
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |    Gap Ack Block #N Start     |     Gap Ack Block #N End      |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                        Duplicate TSN 1                        |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * /                                                               /
 * \                              ...                              \
 * /                                                               /
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                        Duplicate TSN M                        |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param cumulativeTsnAck the Cumulative TSN Ack
 * @param aRwnd            the Advertised Receiver Window Credit, as raw u32 bits
 * @param gapAckBlocks     the Gap Ack Blocks, as offsets relative to {@code cumulativeTsnAck}
 * @param duplicateTsns    the Duplicate TSNs
 */
public record SackChunk(TransmissionSequenceNumber cumulativeTsnAck, int aRwnd, List<GapAckBlock> gapAckBlocks,
                        List<TransmissionSequenceNumber> duplicateTsns) implements Chunk {
    /**
     * The chunk type of this chunk.
     */
    public static final int TYPE = 3;

    /**
     * A single Gap Ack Block within a {@link SackChunk}, indicating the range of Transmission
     * Sequence Numbers (as offsets relative to the Cumulative TSN Ack) that have been received,
     * see <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.4">RFC 9260, section
     * 3.3.4</a>.
     *
     * <p>Both fields are unsigned 16-bit offsets stored in the low 16 bits of an {@code int}.
     * Serialization truncates to 16 bits.
     *
     * @param start the offset of the first TSN of this block, relative to the Cumulative TSN Ack
     * @param end   the offset of the last TSN of this block, relative to the Cumulative TSN Ack
     */
    public record GapAckBlock(int start, int end) {
    }

    /**
     * Parses a raw chunk into this type.
     *
     * @param raw the raw chunk to parse
     * @return the parsed chunk
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw chunk is not a SACK chunk, or with kind
     *                             {@link ChunkParseException.Kind#INVALID_LENGTH} if the value is
     *                             shorter than the fixed 12-byte part or not exactly as long as
     *                             the declared numbers of gap ack blocks and duplicate TSNs
     *                             require
     */
    public static SackChunk parse(RawChunk raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        var valueLength = raw.valueLength();
        if (valueLength < 12) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        var cumulativeTsnAck = new TransmissionSequenceNumber(raw.readU32(0));
        var aRwnd = raw.readU32(4);
        var nbrOfGapBlocks = raw.readU16(8);
        var nbrOfDupTsns = raw.readU16(10);

        if (valueLength != 12 + nbrOfGapBlocks * 4 + nbrOfDupTsns * 4) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        var gapBlocksEnd = 12 + nbrOfGapBlocks * 4;

        var gapAckBlocks = new ArrayList<GapAckBlock>(nbrOfGapBlocks);
        for (var offset = 12; offset < gapBlocksEnd; offset += 4) {
            var start = raw.readU16(offset);
            var end = raw.readU16(offset + 2);
            gapAckBlocks.add(new GapAckBlock(start, end));
        }

        var duplicateTsns = new ArrayList<TransmissionSequenceNumber>(nbrOfDupTsns);
        for (var offset = gapBlocksEnd; offset < valueLength; offset += 4) {
            duplicateTsns.add(new TransmissionSequenceNumber(raw.readU32(offset)));
        }

        return new SackChunk(cumulativeTsnAck, aRwnd, gapAckBlocks, duplicateTsns);
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Chunk.writeChunkHeader(TYPE, 0, valueSize(), output, offset);
        Wire.writeU32(output, valueOffset, cumulativeTsnAck.value());
        Wire.writeU32(output, valueOffset + 4, aRwnd);
        Wire.writeU16(output, valueOffset + 8, gapAckBlocks.size());
        Wire.writeU16(output, valueOffset + 10, duplicateTsns.size());

        var gapBlocksEnd = 12 + gapAckBlocks.size() * 4;

        var blockOffset = valueOffset + 12;
        for (var block : gapAckBlocks) {
            Wire.writeU16(output, blockOffset, block.start());
            Wire.writeU16(output, blockOffset + 2, block.end());
            blockOffset += 4;
        }

        var dupTsnOffset = valueOffset + gapBlocksEnd;
        for (var dupTsn : duplicateTsns) {
            Wire.writeU32(output, dupTsnOffset, dupTsn.value());
            dupTsnOffset += 4;
        }
    }

    @Override
    public int valueSize() {
        return 12 + gapAckBlocks.size() * 4 + duplicateTsns.size() * 4;
    }

    /**
     * Returns the display string of this chunk.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "SACK, cum_ack_tsn=" + cumulativeTsnAck + ", a_rwnd=" + Integer.toUnsignedString(aRwnd);
    }
}
