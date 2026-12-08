// Copyright 2026 The dcSCTP Authors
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

package com.github.auties00.sctp.packet.cause;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.Wire;
import com.github.auties00.sctp.packet.parameter.RawParameter;

class MissingMandatoryParameterErrorCauseTest {
    @Test
    void serializeAndDeserialize() throws ChunkParseException {
        var cause = new MissingMandatoryParameterErrorCause(List.of(7, 13));

        var serialized = new byte[cause.serializedSize()];
        cause.serializeTo(serialized, 0);

        var error = MissingMandatoryParameterErrorCause.parse(
                RawParameter.fromBytes(serialized, 0).parameter());
        assertEquals(List.of(7, 13), error.missingParameters());
    }

    @Test
    void failToDeserializeOnNumParamsOverflow() {
        for (var numParams : new int[]{0x8000_0000, 0xFFFF_FFFF}) {
            var value = new byte[6];
            Wire.writeU32(value, 0, numParams);
            var raw = new RawParameter(MissingMandatoryParameterErrorCause.TYPE, value, 0, value.length);
            var exception = assertThrows(ChunkParseException.class,
                    () -> MissingMandatoryParameterErrorCause.parse(raw));
            assertEquals(ChunkParseException.Kind.INVALID_LENGTH, exception.kind());
        }
    }
}
