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
// Ported to Java from dcsctp (https://github.com/webrtc/dcsctp)

package com.github.auties00.sctp.packet.parameter;

import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.Wire;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/// Covers the typed SSN/TSN Reset and Add Streams request parameters of RFC 6525, which the
/// association must answer, so their request sequence number has to be decoded.
class UnsupportedReconfigRequestParameterTest {
    private static byte[] tlv(int type, int valueLength) {
        var bytes = new byte[4 + ((valueLength + 3) & ~3)];
        Wire.writeU16(bytes, 0, type);
        Wire.writeU16(bytes, 2, 4 + valueLength);
        for (var i = 4; i < 4 + valueLength; i++) {
            bytes[i] = (byte) (0x80 | i);
        }
        return bytes;
    }

    @Test
    @DisplayName("round-trips an Add Outgoing Streams request through the generic parameter parser")
    void addOutgoingRoundTrip() throws ChunkParseException {
        var parameter = new AddOutgoingStreamsRequestParameter(0xFFFF_FFFE, 0xFFFF);
        var bytes = new byte[parameter.serializedSize()];
        parameter.serializeTo(bytes, 0);
        assertEquals(12, bytes.length);
        var parsed = assertInstanceOf(AddOutgoingStreamsRequestParameter.class,
                Parameter.parse(RawParameter.fromBytes(bytes, 0).parameter()));
        assertEquals(parameter, parsed);
    }

    @Test
    @DisplayName("round-trips an Add Incoming Streams request through the generic parameter parser")
    void addIncomingRoundTrip() throws ChunkParseException {
        var parameter = new AddIncomingStreamsRequestParameter(7, 1);
        var bytes = new byte[parameter.serializedSize()];
        parameter.serializeTo(bytes, 0);
        var parsed = assertInstanceOf(AddIncomingStreamsRequestParameter.class,
                Parameter.parse(RawParameter.fromBytes(bytes, 0).parameter()));
        assertEquals(parameter, parsed);
    }

    @Test
    @DisplayName("round-trips an SSN/TSN Reset request through the generic parameter parser")
    void ssnTsnRoundTrip() throws ChunkParseException {
        var parameter = new SsnTsnResetRequestParameter(0x8000_0001);
        var bytes = new byte[parameter.serializedSize()];
        parameter.serializeTo(bytes, 0);
        assertEquals(8, bytes.length);
        var parsed = assertInstanceOf(SsnTsnResetRequestParameter.class,
                Parameter.parse(RawParameter.fromBytes(bytes, 0).parameter()));
        assertEquals(parameter, parsed);
    }

    @ParameterizedTest(name = "type {0}, value length {1}")
    @DisplayName("rejects every value length but the one RFC 6525 fixes")
    @CsvSource({
            "15,0", "15,1", "15,3", "15,5", "15,8", "15,64",
            "17,0", "17,4", "17,6", "17,7", "17,9", "17,12", "17,64",
            "18,0", "18,4", "18,6", "18,7", "18,9", "18,12", "18,64"
    })
    void rejectsMalformedLength(int type, int valueLength) throws ChunkParseException {
        var raw = RawParameter.fromBytes(tlv(type, valueLength), 0).parameter();
        var error = assertThrows(ChunkParseException.class, () -> Parameter.parse(raw));
        assertEquals(ChunkParseException.Kind.INVALID_LENGTH, error.kind());
    }

    @ParameterizedTest(name = "type {0}, value length {1}")
    @DisplayName("decodes the request sequence number of any well-formed request")
    @CsvSource({"15,4", "17,8", "18,8"})
    void decodesSequenceNumber(int type, int valueLength) throws ChunkParseException {
        var bytes = tlv(type, valueLength);
        var expected = Wire.readU32(bytes, 4);
        var parsed = Parameter.parse(RawParameter.fromBytes(bytes, 0).parameter());
        var seq = switch (parsed) {
            case SsnTsnResetRequestParameter p -> p.requestSeqNbr();
            case AddOutgoingStreamsRequestParameter p -> p.requestSeqNbr();
            case AddIncomingStreamsRequestParameter p -> p.requestSeqNbr();
            default -> throw new AssertionError(parsed.toString());
        };
        assertEquals(expected, seq);
    }
}
