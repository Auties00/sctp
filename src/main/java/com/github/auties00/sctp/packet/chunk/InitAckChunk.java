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

import java.util.List;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.Tlv;
import com.github.auties00.sctp.packet.parameter.Parameter;

/**
 * Initiation Acknowledgement (INIT ACK) chunk
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.3">RFC 9260, section
 * 3.3.3</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |   Type = 2    |  Chunk Flags  |         Chunk Length          |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                         Initiate Tag                          |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |               Advertised Receiver Window Credit               |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |  Number of Outbound Streams   |   Number of Inbound Streams   |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                          Initial TSN                          |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * \                                                               \
 * /              Optional/Variable-Length Parameters              /
 * \                                                               \
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param initiateTag        the initiate tag, as raw u32 bits
 * @param aRwnd              the advertised receiver window credit, as raw u32 bits
 * @param nbrOutboundStreams the number of outbound streams, an unsigned 16-bit value in the range
 *                           {@code [0, 65535]}
 * @param nbrInboundStreams  the number of inbound streams, an unsigned 16-bit value in the range
 *                           {@code [0, 65535]}
 * @param initialTsn         the initial TSN
 * @param parameters         the optional/variable-length parameters
 */
public record InitAckChunk(int initiateTag, int aRwnd, int nbrOutboundStreams, int nbrInboundStreams,
                           TransmissionSequenceNumber initialTsn, List<Parameter> parameters) implements Chunk {
    /**
     * The chunk type of this chunk.
     */
    public static final int TYPE = 2;

    /**
     * Parses a raw chunk into this type.
     *
     * @param raw the raw chunk to parse
     * @return the parsed chunk
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             chunk type is not {@link #TYPE}, with kind
     *                             {@link ChunkParseException.Kind#INVALID_LENGTH} if the value is
     *                             smaller than the fixed 16-byte part, or if a nested parameter
     *                             fails to parse
     */
    public static InitAckChunk parse(RawChunk raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        if (raw.valueLength() < 16) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        var initiateTag = raw.readU32(0);
        var aRwnd = raw.readU32(4);
        var nbrOutboundStreams = raw.readU16(8);
        var nbrInboundStreams = raw.readU16(10);
        var initialTsn = new TransmissionSequenceNumber(raw.readU32(12));
        var parameters = Parameter.parametersFromBytes(
                raw.source(), raw.valueOffset() + 16, raw.valueLength() - 16);

        return new InitAckChunk(initiateTag, aRwnd, nbrOutboundStreams, nbrInboundStreams,
                initialTsn, parameters);
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Chunk.writeChunkHeader(TYPE, 0, valueSize(), output, offset);
        Wire.writeU32(output, valueOffset, initiateTag);
        Wire.writeU32(output, valueOffset + 4, aRwnd);
        Wire.writeU16(output, valueOffset + 8, nbrOutboundStreams);
        Wire.writeU16(output, valueOffset + 10, nbrInboundStreams);
        Wire.writeU32(output, valueOffset + 12, initialTsn.value());
        Tlv.serializeSequence(parameters, output, valueOffset + 16);
    }

    @Override
    public int valueSize() {
        return 16 + Tlv.sequenceSize(parameters);
    }

    /**
     * Returns the display string of this chunk.
     *
     * @return the description
     */
    @Override
    public String toString() {
        return "INIT-ACK, initiate_tag=" + Integer.toUnsignedString(initiateTag)
                + ", initial_tsn=" + Integer.toUnsignedString(initialTsn.value());
    }
}
