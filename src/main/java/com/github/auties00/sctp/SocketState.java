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
 * The socket/association state.
 */
public enum SocketState {
    /**
     * The socket is closed.
     */
    CLOSED,

    /**
     * The socket has initiated a connection, which is not yet established. Note that for incoming
     * connections and for reconnections when the socket is already connected, the socket will not
     * transition to this state.
     */
    CONNECTING,

    /**
     * The socket is connected, and the connection is established.
     */
    CONNECTED,

    /**
     * The socket is shutting down, and the connection is not yet closed.
     */
    SHUTTING_DOWN
}
