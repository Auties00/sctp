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

package com.github.auties00.sctp.packet;

import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.ZeroChecksumMethod;
import com.github.auties00.sctp.sequence.FragmentSequenceNumber;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.packet.SctpMath;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import com.github.auties00.sctp.packet.chunk.AbortChunk;
import com.github.auties00.sctp.packet.chunk.Chunk;
import com.github.auties00.sctp.packet.chunk.CookieAckChunk;
import com.github.auties00.sctp.packet.chunk.DataChunk;
import com.github.auties00.sctp.packet.cause.ErrorCause;
import com.github.auties00.sctp.packet.chunk.SackChunk.GapAckBlock;
import com.github.auties00.sctp.packet.chunk.InitChunk;
import com.github.auties00.sctp.packet.parameter.Parameter;
import com.github.auties00.sctp.packet.chunk.SackChunk;
import com.github.auties00.sctp.packet.cause.UserInitiatedAbortErrorCause;

class SctpPacketTest {
    private static final int VERIFICATION_TAG = 0x12345678;

    @Test
    void deserializeSimplePacketFromCapture() throws PacketParseException {
        // Stream Control Transmission Protocol
        //   Source port: 5000
        //   Destination port: 5000
        //   Verification tag: 0x00000000
        //   Checksum: 0xaa019d33 [unverified]
        //   INIT chunk (Outbound streams: 1000, inbound streams: 1000)
        //     Chunk type: INIT (1)
        //       Chunk flags: 0x00
        //       Chunk length: 90
        //       Initiate tag: 0x0eddca08
        //       Advertised receiver window credit (a_rwnd): 131072
        //       Number of outbound streams: 1000
        //       Number of inbound streams: 1000
        //       Initial TSN: 1426601527
        //       ECN parameter
        //         Parameter type: ECN (0x8000)
        //         Parameter length: 4
        //       Forward TSN supported parameter
        //         Parameter type: Forward TSN supported (0xc000)
        //         Parameter length: 4
        //       Supported Extensions parameter
        //         Parameter type: Supported Extensions (0x8008)
        //         Parameter length: 9
        //         Supported chunk type: FORWARD_TSN (192)
        //         Supported chunk type: AUTH (15)
        //         Supported chunk type: ASCONF (193)
        //         Supported chunk type: ASCONF_ACK (128)
        //         Supported chunk type: RE_CONFIG (130)
        //         Parameter padding: 000000
        //       Random parameter
        //         Parameter type: Random (0x8002)
        //         Parameter length: 36
        //         Random number: c5a86155090e6f420050634cc8d6b908dfd53e17c99...
        //       Requested HMAC Algorithm parameter
        //         Parameter type: Requested HMAC Algorithm (0x8004)
        //         Parameter length: 6
        //         HMAC identifier: SHA-1 (1)
        //         Parameter padding: 0000
        //       Authenticated Chunk list parameter
        //         Parameter type: Authenticated Chunk list (0x8003)
        //         Parameter length: 6
        //         Chunk type: ASCONF_ACK (128)
        //         Chunk type: ASCONF (193)
        //       Chunk padding: 0000
        final byte[] bytes = {
                0x13, (byte) 0x88, 0x13, (byte) 0x88, 0x00, 0x00, 0x00, 0x00, (byte) 0xaa, 0x01, (byte) 0x9d, 0x33, 0x01, 0x00,
                0x00, 0x5a, 0x0e, (byte) 0xdd, (byte) 0xca, 0x08, 0x00, 0x02, 0x00, 0x00, 0x03, (byte) 0xe8, 0x03, (byte) 0xe8,
                0x55, 0x08, 0x36, 0x37, (byte) 0x80, 0x00, 0x00, 0x04, (byte) 0xc0, 0x00, 0x00, 0x04, (byte) 0x80, 0x08,
                0x00, 0x09, (byte) 0xc0, 0x0f, (byte) 0xc1, (byte) 0x80, (byte) 0x82, 0x00, 0x00, 0x00, (byte) 0x80, 0x02, 0x00, 0x24,
                (byte) 0xc5, (byte) 0xa8, 0x61, 0x55, 0x09, 0x0e, 0x6f, 0x42, 0x00, 0x50, 0x63, 0x4c, (byte) 0xc8, (byte) 0xd6,
                (byte) 0xb9, 0x08, (byte) 0xdf, (byte) 0xd5, 0x3e, 0x17, (byte) 0xc9, (byte) 0x9c, (byte) 0xb1, 0x43, 0x28, 0x4e, (byte) 0xaf, 0x64,
                0x68, 0x2a, (byte) 0xc2, (byte) 0x97, (byte) 0x80, 0x04, 0x00, 0x06, 0x00, 0x01, 0x00, 0x00, (byte) 0x80, 0x03,
                0x00, 0x06, (byte) 0x80, (byte) 0xc1, 0x00, 0x00,
        };

        var packet = SctpPacket.fromBytes(bytes, SctpOptions.defaults());
        assertEquals(5000, packet.commonHeader().sourcePort());
        assertEquals(5000, packet.commonHeader().destinationPort());
        assertEquals(0, packet.commonHeader().verificationTag());
        assertEquals(0xaa019d33, packet.commonHeader().checksum());

        assertEquals(1, packet.chunks().size());
        var init = assertInstanceOf(InitChunk.class, packet.chunks().get(0));
        assertEquals(new TransmissionSequenceNumber(1426601527), init.initialTsn());
    }

    @Test
    void deserializePacketWithTwoChunks() throws PacketParseException {
        // Stream Control Transmission Protocol, Src Port: 1234 (1234),
        //   Dst Port: 4321 (4321)
        //     Source port: 1234
        //     Destination port: 4321
        //     Verification tag: 0x697e3a4e
        //     [Association index: 3]
        //     Checksum: 0xc06e8b36 [unverified]
        //     [Checksum Status: Unverified]
        //     COOKIE_ACK chunk
        //         Chunk type: COOKIE_ACK (11)
        //         Chunk flags: 0x00
        //         Chunk length: 4
        //     SACK chunk (Cumulative TSN: 2930332242, a_rwnd: 131072,
        //       gaps: 0, duplicate TSNs: 0)
        //         Chunk type: SACK (3)
        //         Chunk flags: 0x00
        //         Chunk length: 16
        //         Cumulative TSN ACK: 2930332242
        //         Advertised receiver window credit (a_rwnd): 131072
        //         Number of gap acknowledgement blocks: 0
        //         Number of duplicated TSNs: 0
        final byte[] bytes = {
                0x04, (byte) 0xd2, 0x10, (byte) 0xe1, 0x69, 0x7e, 0x3a, 0x4e, (byte) 0xc0, 0x6e, (byte) 0x8b, 0x36, 0x0b, 0x00,
                0x00, 0x04, 0x03, 0x00, 0x00, 0x10, (byte) 0xae, (byte) 0xa9, 0x52, 0x52, 0x00, 0x02, 0x00, 0x00,
                0x00, 0x00, 0x00, 0x00,
        };

        var packet = SctpPacket.fromBytes(bytes, SctpOptions.defaults());
        assertEquals(1234, packet.commonHeader().sourcePort());
        assertEquals(4321, packet.commonHeader().destinationPort());
        assertEquals(0x697e3a4e, packet.commonHeader().verificationTag());
        assertEquals(0xc06e8b36, packet.commonHeader().checksum());

        assertEquals(2, packet.chunks().size());
        assertInstanceOf(CookieAckChunk.class, packet.chunks().get(0));
        assertInstanceOf(SackChunk.class, packet.chunks().get(1));
    }

    @Test
    void deserializePacketWithWrongChecksum() {
        // Stream Control Transmission Protocol, Src Port: 5000 (5000),
        //   Dst Port: 5000 (5000)
        //     Source port: 5000
        //     Destination port: 5000
        //     Verification tag: 0x0eddca08
        //     [Association index: 1]
        //     Checksum: 0x2a81f531 [unverified]
        //     [Checksum Status: Unverified]
        //     SACK chunk (Cumulative TSN: 1426601536, a_rwnd: 131072,
        //       gaps: 0, duplicate TSNs: 0)
        //         Chunk type: SACK (3)
        //         Chunk flags: 0x00
        //         Chunk length: 16
        //         Cumulative TSN ACK: 1426601536
        //         Advertised receiver window credit (a_rwnd): 131072
        //         Number of gap acknowledgement blocks: 0
        //         Number of duplicated TSNs: 0
        final byte[] bytes = {
                0x13, (byte) 0x88, 0x13, (byte) 0x88, 0x0e, (byte) 0xdd, (byte) 0xca, 0x08, 0x2a, (byte) 0x81, (byte) 0xf5, 0x31, 0x03, 0x00,
                0x00, 0x10, 0x55, 0x08, 0x36, 0x40, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        };

        assertThrows(PacketParseException.class,
                () -> SctpPacket.fromBytes(bytes, SctpOptions.defaults()));
    }

    @Test
    void deserializePacketDontValidateChecksum() throws PacketParseException {
        // Stream Control Transmission Protocol, Src Port: 5000 (5000),
        //   Dst Port: 5000 (5000)
        //     Source port: 5000
        //     Destination port: 5000
        //     Verification tag: 0x0eddca08
        //     [Association index: 1]
        //     Checksum: 0x2a81f531 [unverified]
        //     [Checksum Status: Unverified]
        //     SACK chunk (Cumulative TSN: 1426601536, a_rwnd: 131072,
        //       gaps: 0, duplicate TSNs: 0)
        //         Chunk type: SACK (3)
        //         Chunk flags: 0x00
        //         Chunk length: 16
        //         Cumulative TSN ACK: 1426601536
        //         Advertised receiver window credit (a_rwnd): 131072
        //         Number of gap acknowledgement blocks: 0
        //         Number of duplicated TSNs: 0
        final byte[] bytes = {
                0x13, (byte) 0x88, 0x13, (byte) 0x88, 0x0e, (byte) 0xdd, (byte) 0xca, 0x08, 0x2a, (byte) 0x81, (byte) 0xf5, 0x31, 0x03, 0x00,
                0x00, 0x10, 0x55, 0x08, 0x36, 0x40, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        };

        var options = SctpOptions.builder().disableChecksumVerification(true).build();
        var packet = SctpPacket.fromBytes(bytes, options);

        assertEquals(5000, packet.commonHeader().sourcePort());
        assertEquals(5000, packet.commonHeader().destinationPort());
        assertEquals(0x0eddca08, packet.commonHeader().verificationTag());
        assertEquals(0x2a81f531, packet.commonHeader().checksum());
    }

    @Test
    void serializeAndDeserializeSingleChunk() throws PacketParseException {
        var options = SctpOptions.defaults();

        var b = SctpPacket.builder(
                VERIFICATION_TAG,
                options.localPort(),
                options.remotePort(),
                options.mtu());

        b.add(new InitChunk(123, 456, 65535, 65534, new TransmissionSequenceNumber(789), List.of()));
        var serialized = b.build();

        var packet = SctpPacket.fromBytes(serialized, SctpOptions.defaults());

        assertEquals(VERIFICATION_TAG, packet.commonHeader().verificationTag());
        assertEquals(1, packet.chunks().size());
        var init = assertInstanceOf(InitChunk.class, packet.chunks().get(0));
        assertEquals(123, init.initiateTag());
        assertEquals(456, init.aRwnd());
        assertEquals(65535, init.nbrOutboundStreams());
        assertEquals(65534, init.nbrInboundStreams());
        assertEquals(new TransmissionSequenceNumber(789), init.initialTsn());
    }

    @Test
    void serializeAndDeserializeThreeChunks() throws PacketParseException {
        var options = SctpOptions.defaults();
        var b = SctpPacket.builder(
                VERIFICATION_TAG,
                options.localPort(),
                options.remotePort(),
                options.mtu());
        b.add(new SackChunk(
                new TransmissionSequenceNumber(999),
                456,
                List.of(new GapAckBlock(2, 3)),
                List.of(new TransmissionSequenceNumber(1), new TransmissionSequenceNumber(2), new TransmissionSequenceNumber(3))));
        var data1 = new DataFragment(
                StreamKey.ordered(new StreamId(456)),
                new StreamSequenceNumber(789),
                new MessageId(0),
                new FragmentSequenceNumber(0),
                new PayloadProtocolId(9090),
                new byte[]{1, 2, 3, 4, 5},
                false,
                false);
        b.add(new DataChunk(new TransmissionSequenceNumber(123), data1));
        var data2 = new DataFragment(
                StreamKey.ordered(new StreamId(654)),
                new StreamSequenceNumber(789),
                new MessageId(0),
                new FragmentSequenceNumber(0),
                new PayloadProtocolId(909),
                new byte[]{5, 4, 3, 2, 1},
                false,
                false);
        b.add(new DataChunk(new TransmissionSequenceNumber(124), data2));
        var serialized = b.build();

        var packet = SctpPacket.fromBytes(serialized, SctpOptions.defaults());

        assertEquals(VERIFICATION_TAG, packet.commonHeader().verificationTag());
        assertEquals(3, packet.chunks().size());
        var sack = assertInstanceOf(SackChunk.class, packet.chunks().get(0));
        var firstData = assertInstanceOf(DataChunk.class, packet.chunks().get(1));
        var secondData = assertInstanceOf(DataChunk.class, packet.chunks().get(2));

        assertEquals(new TransmissionSequenceNumber(999), sack.cumulativeTsnAck());
        assertEquals(new TransmissionSequenceNumber(123), firstData.tsn());
        assertEquals(new TransmissionSequenceNumber(124), secondData.tsn());
    }

    @Test
    void parseAbortWithEmptyCause() throws PacketParseException {
        var options = SctpOptions.defaults();
        var bytes = SctpPacket.builder(
                VERIFICATION_TAG,
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new AbortChunk(false, List.<ErrorCause>of(new UserInitiatedAbortErrorCause(""))))
                .build();

        var packet = SctpPacket.fromBytes(bytes, SctpOptions.defaults());
        assertEquals(1, packet.chunks().size());
        var abort = assertInstanceOf(AbortChunk.class, packet.chunks().get(0));
        assertEquals(1, abort.errorCauses().size());
        var reason = assertInstanceOf(UserInitiatedAbortErrorCause.class, abort.errorCauses().get(0));
        assertEquals("", reason.reason());
    }

    @Test
    void detectPacketWithZeroSizeChunk() {
        final byte[] bytes = {
                (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, 0x0a, 0x0a, 0x0a, 0x5c, 0x0a, 0x0a, 0x0a, 0x0a, 0x0a,
                0x00, 0x00, 0x00,
        };

        assertThrows(PacketParseException.class,
                () -> SctpPacket.fromBytes(bytes, SctpOptions.defaults()));
    }

    @Test
    void returnsCorrectSpaceAvailableToStayWithinMtu() {
        // Chunks will be padded to an even 4 bytes, so the maximum packet size should be rounded
        // down.
        final var mtu = 1191;
        final var sctpPacketHeaderSize = 12;
        final var maxPacketSize = SctpMath.roundDownTo4(mtu);

        var options = SctpOptions.builder().mtu(mtu).build();

        var builder = SctpPacket.builder(
                VERIFICATION_TAG,
                options.localPort(),
                options.remotePort(),
                options.mtu());

        assertEquals(maxPacketSize - sctpPacketHeaderSize, builder.bytesRemaining());

        // Add a smaller chunk first.
        var payload1 = new byte[183];
        var data1 = new DataFragment(
                StreamKey.ordered(new StreamId(0)),
                new StreamSequenceNumber(0),
                new MessageId(0),
                new FragmentSequenceNumber(0),
                new PayloadProtocolId(0),
                payload1,
                false,
                false);
        builder.add(new DataChunk(new TransmissionSequenceNumber(1), data1));
        var chunk1Size = SctpMath.roundUpTo4(DataChunk.HEADER_SIZE + payload1.length);
        assertEquals(
                maxPacketSize - sctpPacketHeaderSize - chunk1Size,
                builder.bytesRemaining());
        assertEquals(976, builder.bytesRemaining());

        var payload2 = new byte[957];
        var data2 = new DataFragment(
                StreamKey.ordered(new StreamId(0)),
                new StreamSequenceNumber(0),
                new MessageId(0),
                new FragmentSequenceNumber(0),
                new PayloadProtocolId(0),
                payload2,
                false,
                false);
        builder.add(new DataChunk(new TransmissionSequenceNumber(2), data2));
        var chunk2Size = SctpMath.roundUpTo4(DataChunk.HEADER_SIZE + payload2.length);
        assertEquals(
                maxPacketSize - sctpPacketHeaderSize - chunk1Size - chunk2Size,
                builder.bytesRemaining());
        assertEquals(0, builder.bytesRemaining());
    }

    @Test
    void acceptsZeroSetZeroChecksum() throws PacketParseException {
        // Stream Control Transmission Protocol, Src Port: 5000 (5000),
        //   Dst Port: 5000 (5000)
        //     Source port: 5000
        //     Destination port: 5000
        //     Verification tag: 0x0eddca08
        //     [Association index: 1]
        //     Checksum: 0x00000000 [unverified]
        //     [Checksum Status: Unverified]
        //     SACK chunk (Cumulative TSN: 1426601536, a_rwnd: 131072,
        //       gaps: 0, duplicate TSNs: 0)
        //         Chunk type: SACK (3)
        //         Chunk flags: 0x00
        //         Chunk length: 16
        //         Cumulative TSN ACK: 1426601536
        //         Advertised receiver window credit (a_rwnd): 131072
        //         Number of gap acknowledgement blocks: 0
        //         Number of duplicated TSNs: 0
        final byte[] bytes = {
                0x13, (byte) 0x88, 0x13, (byte) 0x88, 0x0e, (byte) 0xdd, (byte) 0xca, 0x08, 0x00, 0x00, 0x00, 0x00, 0x03, 0x00,
                0x00, 0x10, 0x55, 0x08, 0x36, 0x40, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        };

        var options = SctpOptions.builder()
                .disableChecksumVerification(false)
                .zeroChecksumMethod(ZeroChecksumMethod.LOWER_LAYER_DTLS)
                .build();
        var packet = SctpPacket.fromBytes(bytes, options);

        assertEquals(5000, packet.commonHeader().sourcePort());
        assertEquals(5000, packet.commonHeader().destinationPort());
        assertEquals(0x0eddca08, packet.commonHeader().verificationTag());
        assertEquals(0x00000000, packet.commonHeader().checksum());
    }

    @Test
    void rejectsNonZeroIncorrectChecksumWhenZeroChecksumIsActive() {
        // Stream Control Transmission Protocol, Src Port: 5000 (5000),
        //   Dst Port: 5000 (5000)
        //     Source port: 5000
        //     Destination port: 5000
        //     Verification tag: 0x0eddca08
        //     [Association index: 1]
        //     Checksum: 0x00000001 [unverified]
        //     [Checksum Status: Unverified]
        //     SACK chunk (Cumulative TSN: 1426601536, a_rwnd: 131072,
        //       gaps: 0, duplicate TSNs: 0)
        //         Chunk type: SACK (3)
        //         Chunk flags: 0x00
        //         Chunk length: 16
        //         Cumulative TSN ACK: 1426601536
        //         Advertised receiver window credit (a_rwnd): 131072
        //         Number of gap acknowledgement blocks: 0
        //         Number of duplicated TSNs: 0
        final byte[] bytes = {
                0x13, (byte) 0x88, 0x13, (byte) 0x88, 0x0e, (byte) 0xdd, (byte) 0xca, 0x08, 0x01, 0x00, 0x00, 0x00, 0x03, 0x00,
                0x00, 0x10, 0x55, 0x08, 0x36, 0x40, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        };

        var options = SctpOptions.builder()
                .disableChecksumVerification(false)
                .zeroChecksumMethod(ZeroChecksumMethod.LOWER_LAYER_DTLS)
                .build();
        assertThrows(PacketParseException.class, () -> SctpPacket.fromBytes(bytes, options));
    }

    @Test
    void writePacketWithCalculatedChecksum() {
        var options = SctpOptions.defaults();
        var b = SctpPacket.builder(
                VERIFICATION_TAG,
                options.localPort(),
                options.remotePort(),
                options.mtu());
        b.add(new SackChunk(new TransmissionSequenceNumber(999), 456, List.of(), List.of()));

        final byte[] bytes = {
                0x13, (byte) 0x88, 0x13, (byte) 0x88, 0x12, 0x34, 0x56, 0x78, //
                0x07, (byte) 0xe8, 0x38, 0x77, // checksum
                0x03, 0x00, 0x00, 0x10, 0x00, 0x00, 0x03, (byte) 0xe7, 0x00, 0x00, 0x01, (byte) 0xc8, 0x00, 0x00,
                0x00, 0x00,
        };
        assertArrayEquals(bytes, b.build());
    }

    private static byte[] dataPacket(int size, int seed) {
        var options = SctpOptions.defaults();
        var builder = SctpPacket.builder(VERIFICATION_TAG, options.localPort(), options.remotePort(), 65535);
        var user = new byte[size];
        new Random(seed).nextBytes(user);
        builder.add(new DataChunk(new TransmissionSequenceNumber(seed), new DataFragment(
                StreamKey.ordered(new StreamId(1)),
                new StreamSequenceNumber(0),
                new MessageId(0),
                new FragmentSequenceNumber(0),
                new PayloadProtocolId(53),
                user,
                true,
                true)));
        builder.add(new SackChunk(new TransmissionSequenceNumber(seed), 1000, List.of(), List.of()));
        return builder.build();
    }

    @Test
    void parsePacketAtTheStartOfALargerOwnedBuffer() throws PacketParseException {
        var exact = dataPacket(800, 3);
        var buffer = Arrays.copyOf(exact, exact.length + 17);
        Arrays.fill(buffer, exact.length, buffer.length, (byte) 0x5A);

        var packet = SctpPacket.fromBytes(buffer, exact.length, SctpOptions.defaults(), true);

        var expected = SctpPacket.fromBytes(exact, SctpOptions.defaults());
        assertEquals(expected.commonHeader(), packet.commonHeader());
        assertEquals(2, packet.chunks().size());
        var data = assertInstanceOf(DataChunk.class, packet.chunks().get(0));
        assertSame(buffer, data.data().payload(), "the user data of an owned packet is not copied");
        assertArrayEquals(((DataChunk) expected.chunks().get(0)).data().payloadBytes(), data.data().payloadBytes());
        assertInstanceOf(SackChunk.class, packet.chunks().get(1));
        assertThrows(PacketParseException.class,
                () -> SctpPacket.fromBytes(buffer, SctpOptions.defaults()),
                "the bytes after the packet are not part of it");
        assertThrows(IndexOutOfBoundsException.class,
                () -> SctpPacket.fromBytes(exact, exact.length + 1, SctpOptions.defaults(), false));
    }

    @Test
    void parsePrefixFuzz() {
        var random = new Random(41);
        var options = SctpOptions.builder().disableChecksumVerification(true).build();
        for (var round = 0; round < 20_000; round++) {
            var exact = round % 2 == 0 ? dataPacket(random.nextInt(600), round) : new byte[random.nextInt(64)];
            if (round % 2 != 0) {
                random.nextBytes(exact);
            } else if (random.nextBoolean()) {
                exact[12 + random.nextInt(exact.length - 12)] ^= (byte) (1 << random.nextInt(8));
            }
            var length = random.nextInt(exact.length + 1);
            var prefix = Arrays.copyOf(exact, length);
            var padded = Arrays.copyOf(exact, exact.length + random.nextInt(32));
            for (var index = exact.length; index < padded.length; index++) {
                padded[index] = (byte) random.nextInt();
            }
            String whole;
            try {
                whole = describe(SctpPacket.fromBytes(prefix, options));
            } catch (PacketParseException exception) {
                whole = "fails";
            }
            String bounded;
            try {
                bounded = describe(SctpPacket.fromBytes(padded, length, options, round % 3 == 0));
            } catch (PacketParseException exception) {
                bounded = "fails";
            }
            assertEquals(whole, bounded, "round " + round);
        }
    }

    private static String describe(SctpPacket packet) {
        var text = new StringBuilder(packet.commonHeader().toString());
        for (var chunk : packet.chunks()) {
            text.append('|').append(chunk.getClass().getSimpleName());
            if (chunk instanceof DataChunk data) {
                text.append(Arrays.hashCode(data.data().payloadBytes()));
            }
        }
        return text.toString();
    }

    @Test
    void writePacketWithZeroChecksum() {
        var options = SctpOptions.defaults();
        var b = SctpPacket.builder(
                VERIFICATION_TAG,
                options.localPort(),
                options.remotePort(),
                options.mtu());
        b.writeChecksum(false);
        b.add(new SackChunk(new TransmissionSequenceNumber(999), 456, List.of(), List.of()));

        final byte[] bytes = {
                0x13, (byte) 0x88, 0x13, (byte) 0x88, 0x12, 0x34, 0x56, 0x78, //
                0x00, 0x00, 0x00, 0x00, // checksum
                0x03, 0x00, 0x00, 0x10, 0x00, 0x00, 0x03, (byte) 0xe7, 0x00, 0x00, 0x01, (byte) 0xc8, 0x00, 0x00,
                0x00, 0x00,
        };
        assertArrayEquals(bytes, b.build());
    }
}
