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

package com.github.auties00.sctp.exception;

import com.github.auties00.sctp.ErrorKind;

import java.util.List;
import java.util.Objects;

/**
 * Thrown by a blocking socket operation when the association dies while the operation is in
 * progress or before it could start: the association was aborted (by either peer, for example
 * after too many retransmissions or an {@code ABORT} chunk), the socket was closed, the
 * underlying transport failed, or the association ended through the graceful {@code SHUTDOWN}
 * procedure, which {@link #isShutdown()} tells apart from the others.
 *
 * <p>The {@linkplain #kind() error kind} categorizes what ended the association and
 * {@link #getMessage()} carries the precise reason. When the peer ended the association with an
 * {@code ABORT} chunk, {@link #causeCodes()} lists the error cause codes it carried (RFC 9260,
 * section 3.3.10), such as {@code 12} for a User-Initiated Abort. Once a blocking call has thrown
 * this exception, the socket is permanently dead: every subsequent blocking call throws it as
 * well.
 *
 * @see <a href="https://www.rfc-editor.org/rfc/rfc9260.html#section-3.3.10">RFC 9260, section
 * 3.3.10: Operation Error (ERROR) and its error causes</a>
 */
public final class AssociationAbortedException extends SctpException {
    /**
     * The category of the error that ended the association.
     */
    private final ErrorKind kind;

    /**
     * The error cause codes of the ABORT chunk that ended the association, in the order the
     * chunk carried them.
     */
    private final List<Integer> causeCodes;

    /**
     * Whether the association ended through the graceful SHUTDOWN procedure.
     */
    private final boolean shutdown;

    /**
     * Creates the exception for an association that did not end because of an ABORT chunk
     * carrying error causes.
     *
     * @param kind   the category of the error that ended the association
     * @param reason a description of what ended the association, used as the exception message
     * @throws NullPointerException if {@code kind} is {@code null}
     */
    public AssociationAbortedException(ErrorKind kind, String reason) {
        this(kind, reason, List.of());
    }

    /**
     * Creates the exception.
     *
     * @param kind       the category of the error that ended the association
     * @param reason     a description of what ended the association, used as the exception
     *                   message
     * @param causeCodes the error cause codes of the ABORT chunk that ended the association, each
     *                   an unsigned 16-bit value, empty when there were none; copied
     * @throws NullPointerException     if {@code kind} or {@code causeCodes} or one of its
     *                                  elements is {@code null}
     * @throws IllegalArgumentException if a cause code is not an unsigned 16-bit value
     */
    public AssociationAbortedException(ErrorKind kind, String reason, List<Integer> causeCodes) {
        this(kind, reason, causeCodes, false);
    }

    /**
     * Creates the exception, stating whether the association ended through the graceful SHUTDOWN
     * procedure.
     *
     * @param kind       the category of the error that ended the association
     * @param reason     a description of what ended the association, used as the exception
     *                   message
     * @param causeCodes the error cause codes of the ABORT chunk that ended the association, each
     *                   an unsigned 16-bit value, empty when there were none; copied
     * @param shutdown   whether the association ended through the graceful SHUTDOWN procedure
     *                   (RFC 9260, section 9.2), started by either side, rather than by an abort,
     *                   a local {@code close()} or a failure
     * @throws NullPointerException     if {@code kind} or {@code causeCodes} or one of its
     *                                  elements is {@code null}
     * @throws IllegalArgumentException if a cause code is not an unsigned 16-bit value
     */
    public AssociationAbortedException(ErrorKind kind, String reason, List<Integer> causeCodes,
                                       boolean shutdown) {
        super(reason);
        this.kind = Objects.requireNonNull(kind, "kind");
        this.causeCodes = List.copyOf(causeCodes);
        this.shutdown = shutdown;
        for (var code : this.causeCodes) {
            if (code < 0 || code > 0xFFFF) {
                throw new IllegalArgumentException("cause code out of range: " + code);
            }
        }
    }

    /**
     * Returns the error cause codes of the ABORT chunk that ended the association (RFC 9260,
     * section 3.3.10), in the order the chunk carried them: for example {@code 12} for a
     * User-Initiated Abort or {@code 13} for a Protocol Violation. The list is empty when the
     * association ended for another reason (a local close, too many retransmissions, a failed
     * transport) or the ABORT chunk carried no cause.
     *
     * @return the unmodifiable list of cause codes
     */
    public List<Integer> causeCodes() {
        return causeCodes;
    }

    /**
     * Returns the category of the error that ended the association.
     *
     * @return the error kind
     */
    public ErrorKind kind() {
        return kind;
    }

    /**
     * Returns whether the association ended through the graceful SHUTDOWN procedure (RFC 9260,
     * section 9.2), started by either side, so every message either side sent before it was
     * delivered: a peer closing the association this way is no failure. It is {@code false} when
     * the association was aborted by either side, closed locally with {@code close()}, suspended,
     * or ended because its transport failed; the {@linkplain #kind() kind} is then
     * {@link ErrorKind#NOT_CONNECTED} as for any closed socket.
     *
     * @return whether the association was shut down gracefully
     * @see <a href="https://www.rfc-editor.org/rfc/rfc9260.html#section-9.2">RFC 9260, section
     * 9.2: Shutdown of an Association</a>
     */
    public boolean isShutdown() {
        return shutdown;
    }
}
