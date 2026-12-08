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

import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.sequence.FragmentSequenceNumber;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.Wire;

import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.DataFragment;

/**
 * Payload Data (DATA) chunk
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.1">RFC 9260,
 * section 3.3.1</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |   Type = 0    |  Res  |I|U|B|E|            Length             |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                              TSN                              |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |      Stream Identifier S      |   Stream Sequence Number n    |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                  Payload Protocol Identifier                  |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * \                                                               \
 * /                 User Data (seq n of Stream S)                 /
 * \                                                               \
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param tsn  the transmission sequence number
 * @param data the carried data (stream key, sequence numbers, ppid, payload and fragment flags)
 * @param immediateAck whether the I (Immediate SACK) bit is set, asking the receiver not to
 *                     delay the SACK for the packet carrying the chunk (RFC 7053, part of
 *                     <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.1">RFC
 *                     9260, section 3.3.1</a>)
 */
public record DataChunk(TransmissionSequenceNumber tsn, DataFragment data, boolean immediateAck)
        implements Chunk {
    /**
     * The chunk type of this chunk.
     */
    public static final int TYPE = 0;

    /**
     * The size of the DATA chunk header (the TLV header plus the fixed fields that precede the
     * user data), in bytes.
     */
    public static final int HEADER_SIZE = 16;

    private static final int FLAGS_BIT_END = 0;
    private static final int FLAGS_BIT_BEGINNING = 1;
    private static final int FLAGS_BIT_UNORDERED = 2;
    private static final int FLAGS_BIT_IMMEDIATE_ACK = 3;

    /**
     * Creates a chunk without the I (Immediate SACK) bit.
     *
     * @param tsn  the transmission sequence number
     * @param data the carried data
     */
    public DataChunk(TransmissionSequenceNumber tsn, DataFragment data) {
        this(tsn, data, false);
    }

    /**
     * Parses a raw chunk into a DATA chunk.
     *
     * @param raw the raw chunk to parse
     * @return the parsed chunk
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw chunk is not a DATA chunk, or with kind
     *                             {@link ChunkParseException.Kind#INVALID_LENGTH} if the value is
     *                             smaller than the fixed fields
     */
    public static DataChunk parse(RawChunk raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        if (raw.valueLength() < 12) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        var tsn = new TransmissionSequenceNumber(raw.readU32(0));
        var isUnordered = (raw.flags() & (1 << FLAGS_BIT_UNORDERED)) != 0;
        var streamKey = new StreamKey(isUnordered, new StreamId(raw.readU16(4)));
        var payloadFrom = 12;
        var retained = raw.canRetain(payloadFrom, raw.valueLength());
        var payload = retained ? raw.source() : raw.copyValueRange(payloadFrom, raw.valueLength());
        var payloadOffset = retained ? raw.valueOffset() + payloadFrom : 0;
        var data = new DataFragment(
                streamKey,
                new StreamSequenceNumber(raw.readU16(6)),
                new MessageId(0),
                new FragmentSequenceNumber(0),
                new PayloadProtocolId(Integer.toUnsignedLong(raw.readU32(8))),
                payload,
                payloadOffset,
                raw.valueLength() - payloadFrom,
                (raw.flags() & (1 << FLAGS_BIT_BEGINNING)) != 0,
                (raw.flags() & (1 << FLAGS_BIT_END)) != 0);

        var immediateAck = (raw.flags() & (1 << FLAGS_BIT_IMMEDIATE_ACK)) != 0;

        return new DataChunk(tsn, data, immediateAck);
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var flags = 0;
        if (data.isEnd()) {
            flags |= 1 << FLAGS_BIT_END;
        }
        if (data.isBeginning()) {
            flags |= 1 << FLAGS_BIT_BEGINNING;
        }
        if (data.streamKey().isUnordered()) {
            flags |= 1 << FLAGS_BIT_UNORDERED;
        }
        if (immediateAck) {
            flags |= 1 << FLAGS_BIT_IMMEDIATE_ACK;
        }
        var valueOffset = Chunk.writeChunkHeader(TYPE, flags, valueSize(), output, offset);
        Wire.writeU32(output, valueOffset, tsn.value());
        Wire.writeU16(output, valueOffset + 4, data.streamKey().id().value());
        Wire.writeU16(output, valueOffset + 6, data.ssn().value());
        Wire.writeU32(output, valueOffset + 8, (int) data.ppid().value());
        data.copyPayloadTo(output, valueOffset + 12);
    }

    @Override
    public int valueSize() {
        return 12 + data.payloadLength();
    }

    /**
     * Returns the display string of this chunk, for example
     * {@code DATA, type=ordered::middle, tsn=123, sid=456, ssn=789, ppid=9090, length=5}.
     *
     * @return the string representation
     */
    @Override
    public String toString() {
        return "DATA, type="
                + (data.streamKey().isOrdered() ? "ordered" : "unordered")
                + "::"
                + fragmentDescription()
                + ", tsn=" + tsn
                + ", sid=" + data.streamKey().id().value()
                + ", ssn=" + data.ssn()
                + ", ppid=" + data.ppid().value()
                + ", length=" + data.payloadLength();
    }

    private String fragmentDescription() {
        if (data.isBeginning()) {
            return data.isEnd() ? "complete" : "first";
        }
        return data.isEnd() ? "last" : "middle";
    }
}
