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

import org.junit.jupiter.api.Test;
import com.github.auties00.sctp.packet.ChunkParseException;

class ParameterTest {
    @Test
    void fuzz() {
        var data = new byte[]{0, 16, 0, 8, 0, 0, 0, 0};
        try {
            Parameter.parametersFromBytes(data, 0, data.length);
        } catch (ChunkParseException ignored) {
            // The Rust fuzz regression (`let _ = parameters_from_bytes(DATA)`) only requires that
            // the input is rejected gracefully instead of panicking; a parse error is acceptable.
        }
    }
}
