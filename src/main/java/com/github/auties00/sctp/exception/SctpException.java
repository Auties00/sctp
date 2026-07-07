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

package com.github.auties00.sctp.exception;

/**
 * The root of the checked exceptions thrown by socket operations, so that callers can catch
 * every socket error broadly. The subclasses are sealed hierarchies of actionable error
 * categories: validation failures of a send ({@link SendException}, {@link BatchSendException}),
 * stream reset failures ({@link ResetStreamsException}), suspend attempts on a non-quiescent
 * association ({@link SuspendException}) and the death of the association observed by a blocked
 * call ({@link AssociationAbortedException}).
 */
public abstract sealed class SctpException extends Exception
        permits SendException, BatchSendException, ResetStreamsException, SuspendException,
                AssociationAbortedException {
    SctpException(String message) {
        super(message);
    }
}
