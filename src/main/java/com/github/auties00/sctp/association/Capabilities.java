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

package com.github.auties00.sctp.association;

/**
 * Indicates what the association supports, meaning that both parties support it and that feature
 * can be used.
 *
 * <p>This is the internal, negotiated view of the association's capabilities. It deliberately
 * shares its name with two distinct public counterparts: the queryable
 * {@link com.github.auties00.sctp.NegotiatedCapabilities} record (exposed through the sockets'
 * {@code capabilities()} accessors) and the suspend snapshot
 * {@link com.github.auties00.sctp.SuspendedAssociation.Capabilities}.
 *
 * @param partialReliability               <a href="https://datatracker.ietf.org/doc/html/rfc3758">
 *                                         RFC 3758</a> Partial Reliability Extension
 * @param messageInterleaving              <a href="https://datatracker.ietf.org/doc/html/rfc8260">
 *                                         RFC 8260</a> Stream Schedulers and User Message
 *                                         Interleaving
 * @param reconfig                         <a href="https://datatracker.ietf.org/doc/html/rfc6525">
 *                                         RFC 6525</a> Stream Reconfiguration
 * @param zeroChecksum                     <a href="https://datatracker.ietf.org/doc/html/rfc9653">
 *                                         RFC 9653</a> Zero Checksum
 * @param negotiatedMaximumIncomingStreams negotiated maximum incoming stream count (unsigned
 *                                         16-bit)
 * @param negotiatedMaximumOutgoingStreams negotiated maximum outgoing stream count (unsigned
 *                                         16-bit)
 */
record Capabilities(
        boolean partialReliability,
        boolean messageInterleaving,
        boolean reconfig,
        boolean zeroChecksum,
        int negotiatedMaximumIncomingStreams,
        int negotiatedMaximumOutgoingStreams) {
    /**
     * Returns capabilities with every feature disabled and both stream counts zero.
     *
     * @return the default capabilities
     */
    static Capabilities defaults() {
        return new Capabilities(false, false, false, false, 0, 0);
    }
}
