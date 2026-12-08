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

import com.github.auties00.sctp.ZeroChecksumMethod;
import com.github.auties00.sctp.packet.chunk.ForwardTsnChunk;
import com.github.auties00.sctp.packet.chunk.IDataChunk;
import com.github.auties00.sctp.packet.chunk.IForwardTsnChunk;
import com.github.auties00.sctp.packet.chunk.ReConfigChunk;
import com.github.auties00.sctp.packet.parameter.ForwardTsnSupportedParameter;
import com.github.auties00.sctp.packet.parameter.Parameter;
import com.github.auties00.sctp.packet.parameter.SupportedExtensionsParameter;
import com.github.auties00.sctp.packet.parameter.ZeroChecksumAcceptableParameter;

import java.util.LinkedHashSet;
import java.util.List;

/**
 * What the peer announced it supports in its INIT or INIT ACK chunk, before it is intersected
 * with this socket's options into the negotiated {@link Capabilities} of the association.
 *
 * <p>The state cookie carries these announced capabilities rather than the negotiated ones, and
 * the association created from a COOKIE ECHO negotiates them again against the local options: as
 * the cookie is not signed, a peer that tampers with it can then neither enable an extension this
 * socket did not offer nor raise a stream count above what this socket announced.
 *
 * @param partialReliability    whether the peer supports the
 *                              <a href="https://datatracker.ietf.org/doc/html/rfc3758">RFC 3758</a>
 *                              Partial Reliability Extension
 * @param messageInterleaving   whether the peer supports
 *                              <a href="https://datatracker.ietf.org/doc/html/rfc8260">RFC 8260</a>
 *                              I-DATA and I-FORWARD-TSN chunks
 * @param reconfig              whether the peer supports
 *                              <a href="https://datatracker.ietf.org/doc/html/rfc6525">RFC 6525</a>
 *                              Stream Reconfiguration
 * @param zeroChecksumMethod    the <a href="https://datatracker.ietf.org/doc/html/rfc9653">RFC 9653</a>
 *                              alternate error detection method the peer accepts, or
 *                              {@link ZeroChecksumMethod#NONE}
 * @param nbrOutboundStreams    the peer's announced number of outbound streams (unsigned 16-bit)
 * @param nbrInboundStreams     the peer's announced number of inbound streams (unsigned 16-bit)
 */
record PeerCapabilities(
        boolean partialReliability,
        boolean messageInterleaving,
        boolean reconfig,
        ZeroChecksumMethod zeroChecksumMethod,
        int nbrOutboundStreams,
        int nbrInboundStreams) {
    /**
     * Extracts the capabilities a peer announced in the parameters of its INIT or INIT ACK chunk.
     * Only the first Supported Extensions and the first Zero Checksum Acceptable parameter are
     * considered.
     *
     * @param nbrOutboundStreams the peer's announced number of outbound streams, an unsigned
     *                           16-bit value
     * @param nbrInboundStreams  the peer's announced number of inbound streams, an unsigned
     *                           16-bit value
     * @param parameters         the parameters of the received INIT or INIT ACK chunk
     * @return the announced capabilities
     */
    static PeerCapabilities fromParameters(int nbrOutboundStreams,
                                           int nbrInboundStreams,
                                           List<Parameter> parameters) {
        var supported = new LinkedHashSet<Integer>();
        for (var parameter : parameters) {
            if (parameter instanceof SupportedExtensionsParameter(byte[] chunkTypes)) {
                for (var chunkType : chunkTypes) {
                    supported.add(Byte.toUnsignedInt(chunkType));
                }
                break;
            }
        }

        var hasForwardTsnSupportedParameter = false;
        for (var parameter : parameters) {
            if (parameter instanceof ForwardTsnSupportedParameter) {
                hasForwardTsnSupportedParameter = true;
                break;
            }
        }

        var zeroChecksumMethod = ZeroChecksumMethod.NONE;
        for (var parameter : parameters) {
            if (parameter instanceof ZeroChecksumAcceptableParameter zeroChecksumAcceptable) {
                zeroChecksumMethod = zeroChecksumAcceptable.errorDetectionMethod();
                break;
            }
        }

        return new PeerCapabilities(
                hasForwardTsnSupportedParameter || supported.contains(ForwardTsnChunk.TYPE),
                supported.contains(IDataChunk.TYPE) && supported.contains(IForwardTsnChunk.TYPE),
                supported.contains(ReConfigChunk.TYPE),
                zeroChecksumMethod,
                nbrOutboundStreams,
                nbrInboundStreams);
    }

    /**
     * Returns the capabilities both this socket and the peer support: an extension is used only
     * when the options enable it and the peer announced it, zero checksum only when both use the
     * same alternate error detection method, and each stream count is the smaller of the two
     * announced ones.
     *
     * @param options this socket's options
     * @return the negotiated capabilities
     */
    Capabilities negotiate(SctpOptions options) {
        return new Capabilities(
                options.enablePartialReliability() && partialReliability,
                options.enableMessageInterleaving() && messageInterleaving,
                reconfig,
                options.zeroChecksumMethod() != ZeroChecksumMethod.NONE
                        && options.zeroChecksumMethod() == zeroChecksumMethod,
                Math.min(options.announcedMaximumIncomingStreams(), nbrOutboundStreams),
                Math.min(options.announcedMaximumOutgoingStreams(), nbrInboundStreams));
    }
}
