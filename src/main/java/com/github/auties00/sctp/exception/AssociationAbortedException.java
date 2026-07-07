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

import java.util.Objects;

/**
 * Thrown by a blocking socket operation when the association dies while the operation is in
 * progress or before it could start: the association was aborted (by either peer, for example
 * after too many retransmissions or an {@code ABORT} chunk), the socket was closed, or the
 * underlying transport failed.
 *
 * <p>The {@linkplain #kind() error kind} categorizes what ended the association and
 * {@link #getMessage()} carries the precise reason. Once a blocking call has thrown this
 * exception, the socket is permanently dead: every subsequent blocking call throws it as well.
 */
public final class AssociationAbortedException extends SctpException {
    /**
     * The category of the error that ended the association.
     */
    private final ErrorKind kind;

    /**
     * Creates the exception.
     *
     * @param kind   the category of the error that ended the association
     * @param reason a description of what ended the association, used as the exception message
     * @throws NullPointerException if {@code kind} is {@code null}
     */
    public AssociationAbortedException(ErrorKind kind, String reason) {
        super(reason);
        this.kind = Objects.requireNonNull(kind, "kind");
    }

    /**
     * Returns the category of the error that ended the association.
     *
     * @return the error kind
     */
    public ErrorKind kind() {
        return kind;
    }
}
