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
 * Payload Data supporting Interleaving (I-DATA) chunk
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc8260#section-2.1">RFC 8260,
 * section 2.1</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |   Type = 64   |  Res  |I|U|B|E|       Length = Variable       |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                              TSN                              |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |        Stream Identifier      |           Reserved            |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                      Message Identifier                       |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |    Payload Protocol Identifier / Fragment Sequence Number     |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * \                                                               \
 * /                           User Data                           /
 * \                                                               \
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * <p>Per RFC 8260, the fourth 32-bit word of the fixed fields is a union: it carries the payload
 * protocol identifier on the first fragment of a message (the B bit is set) and the fragment
 * sequence number on all other fragments.
 *
 * @param tsn  the transmission sequence number
 * @param data the carried data (stream key, message/fragment identifiers, ppid, payload and
 *             fragment flags)
 * @param immediateAck whether the I (Immediate SACK) bit is set, asking the receiver not to
 *                     delay the SACK for the packet carrying the chunk (RFC 7053, part of
 *                     <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.1">RFC
 *                     9260, section 3.3.1</a>)
 */
public record IDataChunk(TransmissionSequenceNumber tsn, DataFragment data, boolean immediateAck)
        implements Chunk {
    /**
     * The chunk type of this chunk.
     */
    public static final int TYPE = 64;

    /**
     * The size of the I-DATA chunk header (the TLV header plus the fixed fields that precede the
     * user data), in bytes.
     */
    public static final int HEADER_SIZE = 20;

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
    public IDataChunk(TransmissionSequenceNumber tsn, DataFragment data) {
        this(tsn, data, false);
    }

    /**
     * Parses a raw chunk into an I-DATA chunk.
     *
     * @param raw the raw chunk to parse
     * @return the parsed chunk
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw chunk is not an I-DATA chunk, or with kind
     *                             {@link ChunkParseException.Kind#INVALID_LENGTH} if the value is
     *                             smaller than the fixed fields
     */
    public static IDataChunk parse(RawChunk raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        if (raw.valueLength() < 16) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        var tsn = new TransmissionSequenceNumber(raw.readU32(0));
        var ppidOrFsn = raw.readU32(12);
        var isBeginning = (raw.flags() & (1 << FLAGS_BIT_BEGINNING)) != 0;
        var ppid = isBeginning ? ppidOrFsn : 0;
        var fsn = isBeginning ? 0 : ppidOrFsn;
        var streamId = new StreamId(raw.readU16(4));
        var isUnordered = (raw.flags() & (1 << FLAGS_BIT_UNORDERED)) != 0;
        var payloadFrom = 16;
        var retained = raw.canRetain(payloadFrom, raw.valueLength());
        var payload = retained ? raw.source() : raw.copyValueRange(payloadFrom, raw.valueLength());
        var payloadOffset = retained ? raw.valueOffset() + payloadFrom : 0;
        var data = new DataFragment(
                new StreamKey(isUnordered, streamId),
                new StreamSequenceNumber(0),
                new MessageId(raw.readU32(8)),
                new FragmentSequenceNumber(fsn),
                new PayloadProtocolId(Integer.toUnsignedLong(ppid)),
                payload,
                payloadOffset,
                raw.valueLength() - payloadFrom,
                isBeginning,
                (raw.flags() & (1 << FLAGS_BIT_END)) != 0);

        var immediateAck = (raw.flags() & (1 << FLAGS_BIT_IMMEDIATE_ACK)) != 0;

        return new IDataChunk(tsn, data, immediateAck);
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
        var ppidOrFsn = data.isBeginning() ? (int) data.ppid().value() : data.fsn().value();
        Wire.writeU32(output, valueOffset, tsn.value());
        Wire.writeU16(output, valueOffset + 4, data.streamKey().id().value());
        Wire.writeU16(output, valueOffset + 6, 0);
        Wire.writeU32(output, valueOffset + 8, data.mid().value());
        Wire.writeU32(output, valueOffset + 12, ppidOrFsn);
        data.copyPayloadTo(output, valueOffset + 16);
    }

    @Override
    public int valueSize() {
        return 16 + data.payloadLength();
    }

    /**
     * Returns the display string of this chunk, for example
     * {@code I-DATA, type=ordered::middle, tsn=123, mid=456, ssn=789, ppid=0, length=5}.
     *
     * <p>Note that, exactly like upstream, the {@code mid=} label is followed by the stream
     * identifier and the {@code ssn=} label is followed by the message identifier. The label and
     * value mismatch is an upstream quirk that is preserved verbatim (tests assert on it).
     *
     * @return the string representation
     */
    @Override
    public String toString() {
        return "I-DATA, type="
                + (data.streamKey().isUnordered() ? "unordered" : "ordered")
                + "::"
                + fragmentDescription()
                + ", tsn=" + tsn
                + ", mid=" + data.streamKey().id().value()
                + ", ssn=" + data.mid()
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
