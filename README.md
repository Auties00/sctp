# sctp

**A dependency-free SCTP implementation for WebRTC Data Channels in modern Java.**

> **Disclaimer:** This project was ported from [dcSCTP](https://github.com/webrtc/dcsctp) using [Anthropic's Fable](https://www.anthropic.com/claude/fable)
> and then completely reorganized, redesigned, and optimized by myself to provide a fast and modern Java experience.
> This TLDR exists because I understand that some people would rather not use code for a critical feature
> where AI was heavily involved, and I also think it's important to be upfront about AI usage in general.
> I only developed this project because I needed a user-space implementation of sctp for [Cobalt](https://github.com/Auties00/Cobalt) calls feature, but I hope it can be valuable 
> to others as well.

## What is sctp

WebRTC Data Channels ([RFC 8831](https://datatracker.ietf.org/doc/html/rfc8831)) run SCTP
([RFC 9260](https://datatracker.ietf.org/doc/html/rfc9260)) on top of DTLS. This library implements that
SCTP association and exposes it through two transport-owning endpoint types:

- **`SctpSocket`**: a blocking socket backed by virtual threads, with plain calls that block for
  connection, delivery, and backpressure. No listener interface, no event loop to drive.
- **`SctpChannel`**: a thread-less, non-blocking channel driven by your own event loop or selector.

The protocol engine is a port of [dcSCTP](https://github.com/webrtc/dcsctp), the SCTP implementation
written in Rust by the WebRTC team (the spiritual successor of the C++ version shipped in Chrome),
feature-complete and verified byte-for-byte against its full test suite. The upstream commit the
engine is synced to is recorded in [UPSTREAM](UPSTREAM). Supported protocol features:

- RFC 9260: SCTP core (connection lifecycle, SACK, retransmission, congestion control)
- RFC 3758: Partial Reliability (per-message lifetime and retransmit limits)
- RFC 8260: Stream schedulers and user message interleaving (I-DATA)
- RFC 6525: Stream reconfiguration (resetting)
- RFC 9653: Zero checksum (when a lower layer such as DTLS already detects errors)

## Installation

Requires Java 25.

```xml
<dependency>
    <groupId>com.github.auties00</groupId>
    <artifactId>sctp</artifactId>
    <version>1.1.0</version>
</dependency>
```

## Quickstart: `SctpSocket`

Build a socket over a connected datagram transport: a `DatagramSocket`, a connected blocking
`DatagramChannel`, or any custom `ByteChannel` that moves one datagram per read/write (a DTLS engine,
an in-memory pipe). The builder terminal performs the SCTP handshake; from there everything is a
plain blocking call:

```java
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.SctpSocket;
import com.github.auties00.sctp.StreamId;

var transport = new DatagramSocket();
transport.connect(new InetSocketAddress(host, 5000));

try (var socket = SctpSocket.builder(transport).connect(Duration.ofSeconds(5))) {
    var stream = socket.selectStream(StreamId.of(1));
    stream.send(PayloadProtocolId.of(53), ByteBuffer.wrap(payload)); // blocks on backpressure

    var reply = socket.receive();       // blocks until a message arrives
    handle(reply.payload());            // read-only buffer, never reused: keep it without a copy

    socket.shutdown(Duration.ofSeconds(5)); // graceful; close() alone is abortive
}
```

The stream handle owns every per-stream operation. Per-send attributes are configured fluently, and
a tracked send blocks until the message's final fate is known:

```java
var stream = socket.selectStream(StreamId.of(1));

stream.prepareSend(PayloadProtocolId.of(53))
      .ordered(false)                       // unordered delivery
      .lifetime(Duration.ofSeconds(5))      // RFC 3758: abandon if undelivered in time
      .maxRetransmissions(3)                // RFC 3758: abandon after 3 retransmits
      .send(ByteBuffer.wrap(payload));

var outcome = stream.prepareSend(PayloadProtocolId.of(53))
      .lifetime(Duration.ofSeconds(5))
      .sendTracked(ByteBuffer.wrap(payload)); // DELIVERED, EXPIRED or MAYBE_EXPIRED

stream.reset();                             // RFC 6525, blocks for the RE-CONFIG round-trip
```

The socket is safe to call from any thread (including your own virtual threads) and internally
runs on three threads of its own (a transport reader, a timer, and a transport writer): virtual
threads by default, or threads of the `ThreadFactory` given to the builder's `threadFactory`.
If the association dies,
every blocked and subsequent call throws `AssociationAbortedException`, whose `causeCodes()` list
the error causes of the peer's ABORT (`12` for a user-initiated abort), and whose `isShutdown()`
tells an association either side ended gracefully with `shutdown` from one that was aborted or
failed.

What the peer or the passage of time causes is delivered to optional builder handlers, run after
the socket's lock is released: `onIncomingStreamsReset`, `onBufferedAmountLow` (a stream's buffered
amount fell to the threshold set with `setBufferedAmountLowThreshold`, once per fall),
`onTotalBufferedAmountLow` and `onError` (non-fatal protocol errors, otherwise only logged at
`DEBUG`). Producers that pace themselves can also block with `stream.awaitBufferedAmount(bytes,
timeout)` or `prepareSend(ppid).trySend(payload, timeout)`, both woken by acknowledgements.
`stream.bufferedAmount()` and `socket.totalBufferedAmount()` are read without the socket's lock,
so polling them never waits for the socket's own threads.

Every protocol timer runs on the builder's `clock(SctpClock)`, `System.nanoTime()` by default. A
stack that runs on a clock of its own (a simulation, a test that advances time by hand) passes it
there and calls `socket.runDueTimers()` whenever the clock moves out of step with real time;
`SctpChannel` reads its clock on every `process()` and `nextTimeout()` call.

A transport that already holds each received datagram in a buffer of its own (a DTLS engine)
implements `PacketTransport` and passes it to `SctpSocket.builder(PacketTransport)`: received
buffers are handed to the socket without the copies a `ByteChannel` read makes.

A transport that already runs a receiving thread implements `PushPacketTransport` instead and
pushes each datagram into the `PacketReceiver` the socket hands it at start: the socket runs no
reader, and processes each packet on the pushing thread. When the transport's `send` never waits
(`sendsWithoutBlocking()`), the acknowledgement a packet causes is written from that same thread,
and with `socket.startDelivery(handler)` the messages it completes reach the `MessageHandler` there
too, in order, instead of waiting for `receive()`: a small message then crosses no thread between
the network and the handler.

When this library should own the transport addressing too, hand the builder a transport factory
instead and pass the remote address to the terminal:

```java
var transport = new DatagramSocket(); // unconnected; the builder terminal addresses it
try (var socket = SctpSocket.builder(() -> transport)
        .connect(new InetSocketAddress(host, 5000), Duration.ofSeconds(5))) {
    // ...
}
```

## Event loops: `SctpChannel`

`SctpChannel` is the poll-style counterpart for selector and event-loop stacks: it spawns no threads,
takes no locks, and never blocks. Drive it with three calls: `process()` when the transport is
readable or the deadline elapses, `nextTimeout()` for your selector's wait, and
`pollEvent()`/`pollMessage()` for the outcomes.

```java
var transport = DatagramChannel.open();
transport.connect(new InetSocketAddress(host, 5000));
transport.configureBlocking(false);
var selector = Selector.open();
transport.register(selector, SelectionKey.OP_READ);

try (var channel = SctpChannel.builder(transport).connect()) {
    while (running) {
        var next = channel.nextTimeout();
        selector.select(next == SctpChannel.NO_TIMEOUT ? 0 : Math.max(1, next.toMillis()));
        selector.selectedKeys().clear();

        channel.process(); // drain readable datagrams, fire due timers, flush writes

        for (var event = channel.pollEvent(); event.isPresent(); event = channel.pollEvent()) {
            switch (event.get()) {
                case SocketEvent.Connected() -> onConnected();
                case SocketEvent.Aborted(var kind, var message) -> onAborted(kind, message);
                case SocketEvent.BufferedAmountLow(var streamId) -> resumeWriting(streamId);
                default -> {}
            }
        }
        for (var message = channel.pollMessage(); message.isPresent(); message = channel.pollMessage()) {
            onMessage(message.get());
        }
    }
}
```

The stream grammar is the same (`channel.selectStream(StreamId.of(1)).send(...)`), but send
operations never block: when the send buffer is full they throw `SendException.ResourceExhaustion`,
and backpressure is event-driven through `setBufferedAmountLowThreshold(StreamId, int)` and the
`BufferedAmountLow`/`TotalBufferedAmountLow` events. Delivery tracking is event-driven too: tag a
send with `lifecycleId(...)` and observe the `SocketEvent.Lifecycle` events.

## Streaming sends

On the blocking socket, a single SCTP message can be produced without ever holding the whole payload
in memory: the calling thread pumps fragment-sized reads into the socket, pacing itself on the send
buffer, so memory stays bounded by the congestion window while the peer receives one message.

```java
// Pull style: one message streamed from an InputStream until end of stream
try (var upload = Files.newInputStream(path)) {
    socket.selectStream(StreamId.of(3))
          .prepareSend(PayloadProtocolId.of(53))
          .send(upload);
}

// Push style: one message written through an OutputStream; close() ends the message
try (var message = socket.selectStream(StreamId.of(3))
        .prepareSend(PayloadProtocolId.of(53))
        .openStream()) {
    exporter.writeTo(message);
}
```

Streaming sends require an established association whose peer supports RFC 3758: if the source
fails mid-stream, the partially sent message is abandoned through that machinery (the peer skips
it) and the association remains fully usable.

## Suspend and resume

A quiescent association can be captured and moved (typically to another process) without the peer
ever noticing: `suspend` waits for quiescence, snapshots the association, and retires the socket
silently (nothing on the wire); a builder `resume(...)` terminal is the perfect inverse. The
captured `SuspendedAssociation` is `java.io.Serializable`, so Java-to-Java transfer needs no
custom codec. Never resume the same capture in two processes.

```java
// In the old process:
SuspendedAssociation suspended = socket.suspend(Duration.ofSeconds(5));

// In the new process, over fresh addressing:
var transport = new DatagramSocket();
try (var resumed = SctpSocket.builder(() -> transport).resume(suspended, remoteAddress)) {
    // picks up exactly where the suspended socket stopped
}
```

On timeout, `suspend` throws the highest-priority blocking condition as one of the sealed
`SuspendException` subtypes (`NotConnected`, `SendQueueNotEmpty`, `DataInFlight`,
`ReceiveIncomplete`, `StreamResetPending`), and the socket keeps working. `SctpChannel.suspend()`
is the non-blocking flavor: it captures immediately or throws, and the caller retries after
driving the channel further.

## Benchmarks

The `jmh` directory holds JMH benchmarks of the socket's send and query paths, built against the
installed library and never part of a release:

```shell
mvn -DskipTests install
mvn -f jmh/pom.xml package
java -jar jmh/target/benchmarks.jar -prof com.github.auties00.sctp.jmh.ThreadParkProfiler
```

The `ThreadParkProfiler` reports the threads parked per operation, which counts the hand-offs
between threads and the waits for the socket's lock on a path.

## License

[Apache License 2.0](LICENSE), as a derivative work of [dcSCTP](https://github.com/webrtc/dcsctp)
(Copyright The dcSCTP Authors). See [NOTICE](NOTICE).
