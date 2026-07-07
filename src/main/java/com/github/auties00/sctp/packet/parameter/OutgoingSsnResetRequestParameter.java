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

package com.github.auties00.sctp.packet.parameter;

import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.Wire;

import java.util.ArrayList;
import java.util.List;
import com.github.auties00.sctp.packet.ChunkParseException;

/**
 * Outgoing SSN Reset Request parameter
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc6525#section-4.1">RFC 6525, section
 * 4.1</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |     Parameter Type = 13       | Parameter Length = 16 + 2 * N |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |           Re-configuration Request Sequence Number            |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |           Re-configuration Response Sequence Number           |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                Sender's Last Assigned TSN                     |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |  Stream Number 1 (optional)   |    Stream Number 2 (optional) |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * /                            ......                             /
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |  Stream Number N-1 (optional) |    Stream Number N (optional) |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param requestSeqNbr         the Re-configuration Request Sequence Number, as raw u32 bits
 * @param responseSeqNbr        the Re-configuration Response Sequence Number, as raw u32 bits
 * @param senderLastAssignedTsn the Sender's Last Assigned TSN
 * @param streams               the streams to reset; may be empty (meaning all streams)
 */
public record OutgoingSsnResetRequestParameter(int requestSeqNbr, int responseSeqNbr,
                                               TransmissionSequenceNumber senderLastAssignedTsn,
                                               List<StreamId> streams) implements Parameter {
    /**
     * The parameter type of this parameter.
     */
    public static final int TYPE = 13;

    /**
     * Parses a raw parameter into this type.
     *
     * @param raw the raw parameter to parse
     * @return the parsed parameter
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw parameter is not an Outgoing SSN Reset Request parameter, or
     *                             with kind {@link ChunkParseException.Kind#INVALID_LENGTH} if the
     *                             value is shorter than the fixed 12-byte part or not a multiple
     *                             of two bytes
     */
    public static OutgoingSsnResetRequestParameter parse(RawParameter raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        var valueLength = raw.valueLength();
        if (valueLength < 12 || valueLength % 2 != 0) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        var streams = new ArrayList<StreamId>((valueLength - 12) / 2);
        for (var offset = 12; offset < valueLength; offset += 2) {
            streams.add(new StreamId(raw.readU16(offset)));
        }

        return new OutgoingSsnResetRequestParameter(
                raw.readU32(0),
                raw.readU32(4),
                new TransmissionSequenceNumber(raw.readU32(8)),
                streams);
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Parameter.writeParameterHeader(TYPE, valueSize(), output, offset);
        Wire.writeU32(output, valueOffset, requestSeqNbr);
        Wire.writeU32(output, valueOffset + 4, responseSeqNbr);
        Wire.writeU32(output, valueOffset + 8, senderLastAssignedTsn.value());
        var position = valueOffset + 12;
        for (var streamId : streams) {
            Wire.writeU16(output, position, streamId.value());
            position += 2;
        }
    }

    @Override
    public int valueSize() {
        return 12 + streams.size() * 2;
    }

    /**
     * Returns the display string of this parameter. Note that the upstream
     * message starts with "Incoming SSN Reset Request" even though this is the outgoing variant.
     * This quirk is preserved verbatim.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "Incoming SSN Reset Request, req_seq_nbr=" + Integer.toUnsignedString(requestSeqNbr)
                + ", resp_seq_nbr=" + Integer.toUnsignedString(responseSeqNbr)
                + ", slatsn=" + senderLastAssignedTsn;
    }
}
