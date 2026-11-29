package com.github.auties00.sctp.association;

import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.chunk.ReConfigChunk;
import com.github.auties00.sctp.packet.parameter.AddIncomingStreamsRequestParameter;
import com.github.auties00.sctp.packet.parameter.AddOutgoingStreamsRequestParameter;
import com.github.auties00.sctp.packet.parameter.IncomingSsnResetRequestParameter;
import com.github.auties00.sctp.packet.parameter.OutgoingSsnResetRequestParameter;
import com.github.auties00.sctp.packet.parameter.Parameter;
import com.github.auties00.sctp.packet.parameter.ReconfigurationResponseParameter;
import com.github.auties00.sctp.packet.parameter.SsnTsnResetRequestParameter;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.timer.SocketTime;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks that a received RE-CONFIG chunk is processed only when its parameters are one of the
 * combinations RFC 6525 section 3.1 allows, so that the answer to it always fits one packet: a
 * chunk of 148 Incoming SSN Reset Requests (1,200 bytes) drew a 1,792-byte answer, and one of
 * 2,046 a 24,568-byte answer, larger than one DTLS record.
 */
class ReconfigValidationTest {
    private record Fixture(Association association, Events events, SctpOptions options) {
    }

    private static Fixture fixture() {
        var options = SctpOptions.defaults();
        var capabilities = new Capabilities(false, false, true, false, 0, 0);
        var events = new Events();
        var tcb = new TransmissionControlBlock(options, 0, new TransmissionSequenceNumber(0), 0,
                new TransmissionSequenceNumber(10), 0, 131072, capabilities, events);
        var association = new Association("", options, events, new Random(0));
        association.state(new State.Established(tcb));
        return new Fixture(association, events, options);
    }

    /**
     * Handles the chunk and returns the RE-CONFIG answers sent, checking that each is within the
     * MTU, together with the protocol violations reported.
     */
    private static Outcome handle(Fixture fixture, List<Parameter> parameters) throws Exception {
        fixture.association().streamResetHandler.handleReconfig(SocketTime.zero(), new ReConfigChunk(parameters));
        var answers = new ArrayList<ReConfigChunk>();
        var violations = 0;
        for (var event = fixture.events().nextEvent(); event != null; event = fixture.events().nextEvent()) {
            switch (event) {
                case SocketEvent.SendPacket(var packet) -> {
                    assertTrue(packet.length <= fixture.options().mtu(),
                            "answer of " + packet.length + " bytes exceeds the MTU");
                    for (var chunk : SctpPacket.fromBytes(packet, fixture.options()).chunks()) {
                        if (chunk instanceof ReConfigChunk r) {
                            answers.add(r);
                        }
                    }
                }
                case SocketEvent.Error(var kind, _) when kind == ErrorKind.PROTOCOL_VIOLATION -> violations++;
                default -> {
                }
            }
        }
        return new Outcome(answers, violations);
    }

    private record Outcome(List<ReConfigChunk> answers, int violations) {
    }

    @ParameterizedTest(name = "{0} Incoming SSN Reset Requests")
    @ValueSource(ints = {3, 100, 148, 2046})
    void moreThanTwoParametersAreNotProcessed(int count) throws Exception {
        var fixture = fixture();
        var parameters = new ArrayList<Parameter>();
        for (var i = 0; i < count; i++) {
            parameters.add(new IncomingSsnResetRequestParameter(i, List.of()));
        }
        var outcome = handle(fixture, parameters);
        assertEquals(List.of(), outcome.answers());
        assertEquals(1, outcome.violations());
        assertInstanceOf(State.Established.class, fixture.association().state());
    }

    @Test
    void allowedPairsAreAnsweredInEitherOrder() throws Exception {
        var fixture = fixture();
        var outgoing = new OutgoingSsnResetRequestParameter(
                0, 0, new TransmissionSequenceNumber(9), List.of(new StreamId(1)));
        var incoming = new IncomingSsnResetRequestParameter(1, List.of());
        var outcome = handle(fixture, List.of(outgoing, incoming));
        assertEquals(1, outcome.answers().size());
        assertEquals(2, outcome.answers().getFirst().parameters().size());

        outcome = handle(fixture, List.of(
                new IncomingSsnResetRequestParameter(2, List.of()),
                new OutgoingSsnResetRequestParameter(
                        2, 0, new TransmissionSequenceNumber(9), List.of(new StreamId(2)))));
        assertEquals(1, outcome.answers().size());
        assertEquals(0, outcome.violations());

        outcome = handle(fixture, List.of(
                new AddOutgoingStreamsRequestParameter(3, 1),
                new AddIncomingStreamsRequestParameter(4, 1)));
        assertEquals(1, outcome.answers().size());
        assertEquals(0, outcome.violations());
    }

    @Test
    void disallowedPairsAreNotProcessed() throws Exception {
        var fixture = fixture();
        for (var pair : List.<List<Parameter>>of(
                List.of(new IncomingSsnResetRequestParameter(0, List.of()),
                        new IncomingSsnResetRequestParameter(1, List.of())),
                List.of(new SsnTsnResetRequestParameter(0), new IncomingSsnResetRequestParameter(1, List.of())),
                List.of(new IncomingSsnResetRequestParameter(0, List.of()),
                        new ReconfigurationResponseParameter(0,
                                ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED, Optional.empty())))) {
            var outcome = handle(fixture, pair);
            assertEquals(List.of(), outcome.answers(), "answered " + pair);
            assertEquals(1, outcome.violations());
        }
    }

    static LongStream seeds() {
        return LongStream.range(0, 40);
    }

    @ParameterizedTest(name = "seed {0}")
    @org.junit.jupiter.params.provider.MethodSource("seeds")
    void randomChunksAreAnsweredWithinTheMtu(long seed) throws Exception {
        var random = new Random(seed);
        var fixture = fixture();
        for (var round = 0; round < 20; round++) {
            var count = random.nextInt(4) == 0 ? 1 + random.nextInt(2046) : 1 + random.nextInt(3);
            var parameters = new ArrayList<Parameter>(count);
            for (var i = 0; i < count; i++) {
                var sequence = random.nextInt(8);
                parameters.add(switch (random.nextInt(6)) {
                    case 0 -> new IncomingSsnResetRequestParameter(sequence, List.of());
                    case 1 -> new OutgoingSsnResetRequestParameter(sequence, 0,
                            new TransmissionSequenceNumber(9 - random.nextInt(2)),
                            List.of(new StreamId(random.nextInt(4))));
                    case 2 -> new SsnTsnResetRequestParameter(sequence);
                    case 3 -> new AddOutgoingStreamsRequestParameter(sequence, 1);
                    case 4 -> new AddIncomingStreamsRequestParameter(sequence, 1);
                    default -> new ReconfigurationResponseParameter(sequence,
                            ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED, Optional.empty());
                });
            }
            var outcome = handle(fixture, parameters);
            if (count > 2) {
                assertEquals(List.of(), outcome.answers(), count + " parameters were answered");
            }
            for (var answer : outcome.answers()) {
                assertTrue(answer.parameters().size() <= 2);
            }
            assertInstanceOf(State.Established.class, fixture.association().state());
        }
    }
}
