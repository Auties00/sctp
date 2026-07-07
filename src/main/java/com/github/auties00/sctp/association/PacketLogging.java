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

import com.github.auties00.sctp.timer.SocketTime;

import java.util.Locale;

/**
 * Packet logging, only active when {@link com.github.auties00.sctp.SctpOptions#packetLogging()}
 * is enabled.
 *
 * <p>Packets are logged in a format that Wireshark's {@code text2pcap} tool can import:
 * {@code O 00:00:01.234 0000 0a 0b ... # SCTP_PACKET name} for sent packets and the same line
 * with an {@code I} prefix for received ones. The timestamp is the time elapsed since the socket
 * was created, wrapping around every 24 hours.
 *
 * <p>Dumps are emitted through {@link System.Logger} at {@link System.Logger.Level#DEBUG} and the
 * (byte-by-byte) hex formatting is skipped entirely when that level is not loggable.
 */
final class PacketLogging {
    private static final System.Logger LOGGER = System.getLogger(PacketLogging.class.getName());

    private PacketLogging() {
        throw new UnsupportedOperationException("PacketLogging is a utility class");
    }

    /**
     * Logs a sent or received packet at debug level, in {@code text2pcap} format.
     *
     * @param name the name of the socket, identifying it in the log
     * @param ts   the time the packet was sent or received
     * @param sent true if the packet was sent, false if it was received
     * @param data the serialized packet
     */
    static void logPacket(String name, SocketTime ts, boolean sent, byte[] data) {
        if (!LOGGER.isLoggable(System.Logger.Level.DEBUG)) {
            return;
        }
        var hex = new StringBuilder(data.length * 3);
        for (var b : data) {
            // Locale.ROOT: text2pcap requires ASCII digits, but a bare String.format localizes
            // '%d' conversions (digits and zero padding) under the default locale.
            hex.append(String.format(Locale.ROOT, " %02x", b & 0xFF));
        }
        var prefix = sent ? "O" : "I";
        var remaining = ts.since(SocketTime.zero()).toMillis() % (24L * 60 * 60 * 1000);
        var hours = remaining / (60 * 60 * 1000);
        remaining %= 60 * 60 * 1000;
        var minutes = remaining / (60 * 1000);
        remaining %= 60 * 1000;
        var seconds = remaining / 1000;
        var ms = remaining % 1000;
        LOGGER.log(System.Logger.Level.DEBUG, String.format(
                Locale.ROOT,
                "%s %02d:%02d:%02d.%03d 0000%s # SCTP_PACKET %s",
                prefix, hours, minutes, seconds, ms, hex, name));
    }
}
