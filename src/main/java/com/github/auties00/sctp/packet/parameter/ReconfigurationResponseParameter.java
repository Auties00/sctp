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

import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.Wire;

import java.util.Optional;
import com.github.auties00.sctp.packet.ChunkParseException;

/**
 * Re-configuration Response parameter
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc6525#section-4.4">RFC 6525, section
 * 4.4</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |     Parameter Type = 16       |      Parameter Length         |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |         Re-configuration Response Sequence Number             |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                            Result                             |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                   Sender's Next TSN (optional)                |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                  Receiver's Next TSN (optional)               |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * <p>The two optional TSN fields are either both present (parameter value of 16 bytes) or both
 * absent (parameter value of 8 bytes), which the single {@link NextTsns} component makes
 * structural.
 *
 * @param responseSeqNbr the Re-configuration Response Sequence Number, as raw u32 bits
 * @param result         the result of the re-configuration request
 * @param nextTsns       the Sender's and Receiver's Next TSNs, if present
 */
public record ReconfigurationResponseParameter(int responseSeqNbr,
                                               Result result,
                                               Optional<NextTsns> nextTsns) implements Parameter {
    /**
     * The parameter type of this parameter.
     */
    public static final int TYPE = 16;

    /**
     * The result of a re-configuration request, carried by a
     * {@link ReconfigurationResponseParameter}.
     *
     * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc6525#section-4.4">RFC 6525, section
     * 4.4</a>.
     */
    public enum Result {
        /**
         * Success - Nothing to do (0).
         */
        SUCCESS_NOTHING_TO_DO(0),

        /**
         * Success - Performed (1).
         */
        SUCCESS_PERFORMED(1),

        /**
         * Denied (2).
         */
        DENIED(2),

        /**
         * Error - Wrong SSN (3).
         */
        ERROR_WRONG_SSN(3),

        /**
         * Error - Request already in progress (4).
         */
        ERROR_REQUEST_ALREADY_IN_PROGRESS(4),

        /**
         * Error - Bad Sequence Number (5).
         */
        ERROR_BAD_SEQUENCE_NUMBER(5),

        /**
         * In progress (6).
         */
        IN_PROGRESS(6);

        private final int value;

        Result(int value) {
            this.value = value;
        }

        /**
         * Returns the wire value of this result.
         *
         * @return the wire value, in the range {@code [0, 6]}
         */
        public int value() {
            return value;
        }

        /**
         * Maps a wire value to a result.
         *
         * @param value the wire value, as raw u32 bits
         * @return the matching result
         * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_VALUE} if
         *                             the value is not in the range {@code [0, 6]}
         */
        public static Result fromValue(int value) throws ChunkParseException {
            return switch (value) {
                case 0 -> SUCCESS_NOTHING_TO_DO;
                case 1 -> SUCCESS_PERFORMED;
                case 2 -> DENIED;
                case 3 -> ERROR_WRONG_SSN;
                case 4 -> ERROR_REQUEST_ALREADY_IN_PROGRESS;
                case 5 -> ERROR_BAD_SEQUENCE_NUMBER;
                case 6 -> IN_PROGRESS;
                default -> throw new ChunkParseException(ChunkParseException.Kind.INVALID_VALUE);
            };
        }
    }

    /**
     * The optional pair of Next TSN fields of a {@link ReconfigurationResponseParameter}; the two
     * fields are only ever present together.
     *
     * @param sender   the Sender's Next TSN
     * @param receiver the Receiver's Next TSN
     */
    public record NextTsns(TransmissionSequenceNumber sender, TransmissionSequenceNumber receiver) {
    }

    /**
     * Parses a raw parameter into this type.
     *
     * @param raw the raw parameter to parse
     * @return the parsed parameter
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw parameter is not a Re-configuration Response parameter, with
     *                             kind {@link ChunkParseException.Kind#INVALID_LENGTH} if the
     *                             value is not exactly 8 or 16 bytes long, or with kind
     *                             {@link ChunkParseException.Kind#INVALID_VALUE} if the result
     *                             field carries an unknown value
     */
    public static ReconfigurationResponseParameter parse(RawParameter raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        var valueLength = raw.valueLength();
        var hasNextTsn = valueLength == 16;
        if (valueLength != 8 && !hasNextTsn) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        var responseSeqNbr = raw.readU32(0);
        var result = Result.fromValue(raw.readU32(4));
        var nextTsns = hasNextTsn
                ? Optional.of(new NextTsns(new TransmissionSequenceNumber(raw.readU32(8)), new TransmissionSequenceNumber(raw.readU32(12))))
                : Optional.<NextTsns>empty();

        return new ReconfigurationResponseParameter(responseSeqNbr, result, nextTsns);
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Parameter.writeParameterHeader(TYPE, valueSize(), output, offset);
        Wire.writeU32(output, valueOffset, responseSeqNbr);
        Wire.writeU32(output, valueOffset + 4, result.value());
        if (nextTsns.isPresent()) {
            Wire.writeU32(output, valueOffset + 8, nextTsns.get().sender().value());
            Wire.writeU32(output, valueOffset + 12, nextTsns.get().receiver().value());
        }
    }

    @Override
    public int valueSize() {
        return nextTsns.isPresent() ? 16 : 8;
    }

    /**
     * Returns the display string of this parameter.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "Reconfig Response, seq=" + Integer.toUnsignedString(responseSeqNbr);
    }
}
