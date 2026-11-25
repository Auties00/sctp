/**
 * sctp: a dependency-free SCTP implementation for WebRTC Data Channels (RFC 9260, 8831, 8260,
 * 6525, 3758, 9653) in modern Java, ported from the WebRTC team's dcSCTP Rust implementation.
 *
 * <p>Two transport-owning endpoint types cover the two integration styles:
 * <ul>
 *   <li>{@link com.github.auties00.sctp.SctpSocket}, the blocking headline API: it owns its
 *       datagram transport (a connected {@code DatagramSocket}, a blocking connected
 *       {@code DatagramChannel}, or any custom {@code ByteChannel} such as a DTLS engine), runs
 *       internal virtual threads (a transport reader, a timer and a transport writer; no reader
 *       over a {@code PushPacketTransport}, which pushes its packets in from its own threads),
 *       and is used through plain blocking calls ({@code receive()}, per-stream sends,
 *       streaming sends, blocking stream resets, {@code suspend(Duration)}/resume) or with its
 *       messages handed to a {@code MessageHandler} on the thread that completed them;</li>
 *   <li>{@link com.github.auties00.sctp.SctpChannel}, the thread-less, non-blocking counterpart,
 *       driven by the caller's event loop through {@code process()}, {@code nextTimeout()},
 *       {@code pollEvent()} and {@code pollMessage()}.</li>
 * </ul>
 *
 * <p>The whole public surface lives in {@link com.github.auties00.sctp} and
 * {@code com.github.auties00.sctp.exception}; the packet codec, receive/transmit machinery, the
 * association state machine and the poll-style protocol engine they are built on are encapsulated
 * in unexported packages. The module has no dependencies beyond {@code java.base} and
 * {@code jdk.jfr} (production diagnostics via JDK Flight Recorder events in the {@code "SCTP"}
 * category, a static-check no-op unless a recording enables them).
 */
module com.github.auties00.sctp {
    requires jdk.jfr;
    exports com.github.auties00.sctp;
    exports com.github.auties00.sctp.exception;
}
