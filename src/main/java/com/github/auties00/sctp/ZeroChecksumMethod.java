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

package com.github.auties00.sctp;

/**
 * The alternate error detection method to use when zero-checksum is enabled. See
 * <a href="https://datatracker.ietf.org/doc/html/rfc9653.html">RFC 9653</a>.
 *
 * <p>Zero checksum is negotiated only when both peers are configured with the same explicit
 * alternate error detection method; {@link #NONE} leaves the feature disabled. RFC 9653 allows
 * other registry values on the wire: a peer announcing an error detection method this
 * implementation does not support never matches the locally configured method, so zero checksum
 * stays disabled for that association.
 */
public enum ZeroChecksumMethod {
    /**
     * No alternate error detection method. This is the default.
     */
    NONE,

    /**
     * Use the lower-layer DTLS protocol as the alternate error detection method.
     */
    LOWER_LAYER_DTLS
}
