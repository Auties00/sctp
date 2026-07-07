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

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.timer.BackoffTimer;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.chunk.CookieEchoChunk;

/**
 * The state of the SCTP association state machine, following the states of
 * <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-4">RFC 9260, section 4</a>.
 *
 * <p>Every variant is an immutable record carrying the variant's payload directly; the mutable
 * payloads (the timers and the {@link TransmissionControlBlock}) are shared object references.
 * The six variants of an existing association implement {@link Active}, whose
 * {@link Active#tcb()} is never null. State transitions are performed through the
 * {@link Association}: construct the new variant reusing the same object references and store it
 * with {@link Association#state(State)}.
 */
sealed interface State {
    /**
     * The socket is closed: there is no association.
     */
    record Closed() implements State {
    }

    /**
     * An INIT chunk has been sent and the socket is waiting for the INIT ACK.
     *
     * @param t1Init          the T1-init retransmission timer, guarding the sent INIT chunk
     * @param initialTsn      the initial TSN chosen by the local endpoint
     * @param verificationTag the verification tag chosen by the local endpoint, as raw u32 bits
     */
    record CookieWait(BackoffTimer t1Init,
                      TransmissionSequenceNumber initialTsn,
                      int verificationTag) implements State {
    }

    /**
     * A state with an existing association: the six variants carrying a
     * {@link TransmissionControlBlock}.
     */
    sealed interface Active extends State {
        /**
         * Returns the transmission control block of the association.
         *
         * @return the transmission control block, never {@code null}
         */
        TransmissionControlBlock tcb();
    }

    /**
     * A COOKIE ECHO chunk has been sent and the socket is waiting for the COOKIE ACK.
     *
     * @param t1Cookie        the T1-cookie retransmission timer, guarding the sent COOKIE ECHO
     *                        chunk
     * @param cookieEcho      the sent COOKIE ECHO chunk, kept for retransmissions
     * @param initialTsn      the initial TSN chosen by the local endpoint
     * @param verificationTag the verification tag chosen by the local endpoint, as raw u32 bits
     * @param tcb             the transmission control block of the not-yet-established association
     */
    record CookieEchoed(BackoffTimer t1Cookie,
                        CookieEchoChunk cookieEcho,
                        TransmissionSequenceNumber initialTsn,
                        int verificationTag,
                        TransmissionControlBlock tcb) implements Active {
    }

    /**
     * The association is established.
     *
     * @param tcb the transmission control block of the association
     */
    record Established(TransmissionControlBlock tcb) implements Active {
    }

    /**
     * The local endpoint has requested a graceful shutdown that has not yet been initiated, as
     * there is outstanding data.
     *
     * @param tcb the transmission control block of the association
     */
    record ShutdownPending(TransmissionControlBlock tcb) implements Active {
    }

    /**
     * A SHUTDOWN chunk has been sent and the socket is waiting for the SHUTDOWN ACK.
     *
     * @param t2Shutdown the T2-shutdown retransmission timer, guarding the sent SHUTDOWN chunk
     * @param tcb        the transmission control block of the association being shut down
     */
    record ShutdownSent(BackoffTimer t2Shutdown, TransmissionControlBlock tcb) implements Active {
    }

    /**
     * A SHUTDOWN chunk has been received and the socket is draining outstanding data before
     * responding.
     *
     * @param tcb the transmission control block of the association
     */
    record ShutdownReceived(TransmissionControlBlock tcb) implements Active {
    }

    /**
     * A SHUTDOWN ACK chunk has been sent and the socket is waiting for the SHUTDOWN COMPLETE.
     *
     * @param t2Shutdown the T2-shutdown retransmission timer, guarding the sent SHUTDOWN ACK
     *                   chunk
     * @param tcb        the transmission control block of the association being shut down
     */
    record ShutdownAckSent(BackoffTimer t2Shutdown,
                           TransmissionControlBlock tcb) implements Active {
    }
}
