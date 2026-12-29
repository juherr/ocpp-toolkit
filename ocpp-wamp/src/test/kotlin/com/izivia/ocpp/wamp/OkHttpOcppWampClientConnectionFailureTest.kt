package com.izivia.ocpp.wamp

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.UnsynchronizedAppenderBase
import com.izivia.ocpp.OcppVersion.OCPP_1_6
import com.izivia.ocpp.wamp.client.ConnectionListener
import com.izivia.ocpp.wamp.client.ConnectionState
import com.izivia.ocpp.wamp.client.NotConnectedException
import com.izivia.ocpp.wamp.client.OcppWampClient
import com.izivia.ocpp.wamp.client.autoreconnect.AutoReconnectOcppWampClient
import com.izivia.ocpp.wamp.client.impl.OkHttpOcppWampClient
import com.izivia.ocpp.wamp.messages.WampMessage
import org.http4k.core.Uri
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
import strikt.api.expectThat
import strikt.api.expectThrows
import strikt.assertions.isA
import strikt.assertions.isEmpty
import strikt.assertions.isEqualTo
import strikt.assertions.isFalse
import strikt.assertions.isTrue
import java.io.DataInputStream
import java.io.IOException
import java.net.ConnectException
import java.net.ServerSocket
import java.net.Socket
import java.security.MessageDigest
import java.util.Base64
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread

/**
 * Unless a test starts its own server, nothing listens on the target port, so every attempt fails while the client
 * is still connecting.
 */
class OkHttpOcppWampClientConnectionFailureTest {
    private val target = Uri.of("ws://localhost:${getFreePort()}/ws")

    @Test
    fun `should notify a connection failure, not a connection lost, when connecting fails`() {
        val listener = RecordingListener()
        val client = newClient(autoReconnect = false)

        expectThrows<IOException> { client.connect(listener) }

        expectThat(listener.failures.get()).isEqualTo(1)
        expectThat(listener.lastFailure.get()).isA<ConnectException>()
        expectThat(listener.losses.get()).isEqualTo(0)
    }

    @Test
    fun `should not report a connection lost while auto-reconnect attempts fail`() {
        // a second failure proves the reconnection cycle does not report a connection lost either
        val listener = RecordingListener(expectedFailureCount = 2)
        val client = newClient(autoReconnect = true)

        client.connect(listener)
        try {
            expectThat(listener.expectedFailures.await(5, TimeUnit.SECONDS)).isTrue()
        } finally {
            client.close()
        }

        expectThat(listener.losses.get()).isEqualTo(0)
    }

    @Test
    fun `should notify a connection failure when connecting times out`() {
        ServerSocket(0).use { server ->
            val stall = thread { stallHandshake(server) }
            val listener = RecordingListener()
            val client = newClient(
                autoReconnect = false,
                target = Uri.of("ws://localhost:${server.localPort}/ws"),
                timeoutInMs = 1_000
            )

            expectThrows<IOException> { client.connect(listener) }

            expectThat(listener.failures.get()).isEqualTo(1)
            expectThat(listener.lastFailure.get()).isA<TimeoutException>()
            server.close()
            stall.join(5_000)
        }
    }

    @Test
    fun `should not adopt a handshake that completes after connect timed out`() {
        ServerSocket(0).use { server ->
            val strayUpgraded = CompletableFuture<Boolean>()
            val serving = thread {
                runCatching {
                    server.accept().use { stray ->
                        strayUpgraded.complete(stallThenUpgrade(stray, stallInMs = 2_500))
                    }
                    server.accept().use { next ->
                        upgrade(next)
                        holdUntilClosed(server)
                    }
                }.onFailure { strayUpgraded.completeExceptionally(it) }
            }
            val client = newClient(
                autoReconnect = false,
                target = Uri.of("ws://localhost:${server.localPort}/ws"),
                timeoutInMs = 1_000
            )

            expectThrows<IOException> { client.connect(RecordingListener()) }
                .get { cause }.isA<TimeoutException>()

            // the stray socket is gone before the server could finish its handshake
            expectThat(strayUpgraded.get(5, TimeUnit.SECONDS)).isFalse()
            expectThat(client.state).isEqualTo(ConnectionState.DISCONNECTED)

            val listener = RecordingListener()
            client.connect(listener)
            try {
                expectThat(client.state).isEqualTo(ConnectionState.CONNECTED)
            } finally {
                client.close()
                server.close()
                serving.join(5_000)
            }
            expectThat(listener.losses.get()).isEqualTo(0)
        }
    }

    @Test
    fun `should not let a stale socket failure disturb the next connection`() {
        ServerSocket(0).use { server ->
            val previous = CompletableFuture<Socket>()
            val serving = thread {
                runCatching {
                    previous.complete(server.accept().also { upgrade(it) })
                    server.accept().use { next ->
                        upgrade(next)
                        holdUntilClosed(server)
                    }
                }.onFailure { previous.completeExceptionally(it) }
            }
            val client = newClient(
                autoReconnect = false,
                target = Uri.of("ws://localhost:${server.localPort}/ws"),
                timeoutInMs = 1_000
            )
            client.connect(RecordingListener())
            client.close()
            val listener = RecordingListener()
            client.connect(listener)
            val ignored = CountDownLatch(1)

            withClientLogs({ if ("failure of a stale web socket ignored" in it) ignored.countDown() }) {
                try {
                    // the previous socket fails only now, while the next connection is open
                    previous.get(5, TimeUnit.SECONDS).close()
                    expectThat(ignored.await(5, TimeUnit.SECONDS)).isTrue()

                    expectThat(client.state).isEqualTo(ConnectionState.CONNECTED)
                    expectThat(listener.losses.get()).isEqualTo(0)
                } finally {
                    client.close()
                    server.close()
                    serving.join(5_000)
                }
            }
        }
    }

    @Test
    fun `should reconnect without adopting a handshake that completes after the attempt timed out`() {
        ServerSocket(0).use { server ->
            val strayUpgraded = CompletableFuture<Boolean>()
            val serving = thread {
                runCatching {
                    server.accept().use { stray ->
                        strayUpgraded.complete(stallThenUpgrade(stray, stallInMs = 2_500))
                    }
                    server.accept().use { next ->
                        upgrade(next)
                        holdUntilClosed(server)
                    }
                }.onFailure { strayUpgraded.completeExceptionally(it) }
            }
            val listener = RecordingListener()
            val client = newClient(
                autoReconnect = true,
                target = Uri.of("ws://localhost:${server.localPort}/ws"),
                timeoutInMs = 1_000
            )

            client.connect(listener)
            try {
                expectThat(listener.connected.await(10, TimeUnit.SECONDS)).isTrue()
                expectThat(strayUpgraded.get(5, TimeUnit.SECONDS)).isFalse()
                expectThat(client.state).isEqualTo(ConnectionState.CONNECTED)
            } finally {
                client.close()
                server.close()
                serving.join(5_000)
            }
            expectThat(listener.losses.get()).isEqualTo(0)
        }
    }

    @Test
    fun `should abort the pending connection when closed while connecting`() {
        ServerSocket(0).use { server ->
            val requested = CountDownLatch(1)
            val strayUpgraded = CompletableFuture<Boolean>()
            val serving = thread {
                runCatching {
                    server.accept().use { stray ->
                        strayUpgraded.complete(stallThenUpgrade(stray, stallInMs = 2_500, requested))
                    }
                }.onFailure { strayUpgraded.completeExceptionally(it) }
            }
            // the attempt would outlive the stall: only close() can end it before the handshake completes
            val client = newClient(autoReconnect = false, target = targetOf(server), timeoutInMs = 20_000)
            val listener = RecordingListener()
            val connecting = connectAsync(client, listener)
            expectThat(requested.await(5, TimeUnit.SECONDS)).isTrue()

            client.close()

            expectThat(strayUpgraded.get(10, TimeUnit.SECONDS)).isFalse()
            // connect() is woken up, it does not wait for its timeout
            expectThrows<ExecutionException> { connecting.get(5, TimeUnit.SECONDS) }
                .get { cause }.isA<IOException>()
            expectThat(client.state).isEqualTo(ConnectionState.DISCONNECTED)
            expectThat(listener.failures.get()).isEqualTo(0)
            expectThat(listener.losses.get()).isEqualTo(0)
            serving.join(5_000)
        }
    }

    @Test
    fun `should not let an attempt aborted by close disturb the next connection`() {
        ServerSocket(0).use { server ->
            val requested = CountDownLatch(1)
            val serving = thread {
                runCatching {
                    val stray = server.accept()
                    // stalled aside, so that the next connection is accepted meanwhile
                    thread { runCatching { stray.use { stallThenUpgrade(it, stallInMs = 20_000, requested) } } }
                    server.accept().use { next ->
                        upgrade(next)
                        holdUntilClosed(server)
                    }
                }
            }
            val client = newClient(autoReconnect = false, target = targetOf(server), timeoutInMs = 2_000)
            val nextConnected = CountDownLatch(1)
            val listener = RecordingListener()

            // the aborted attempt is held right before its cleanup until the next connection is open
            withClientLogs({ if ("error when connecting" in it) nextConnected.await(10, TimeUnit.SECONDS) }) {
                val aborted = connectAsync(client, RecordingListener())
                try {
                    expectThat(requested.await(5, TimeUnit.SECONDS)).isTrue()
                    client.close()
                    client.connect(listener)
                    nextConnected.countDown()

                    expectThrows<ExecutionException> { aborted.get(10, TimeUnit.SECONDS) }
                        .get { cause }.isA<IOException>()
                    expectThat(client.state).isEqualTo(ConnectionState.CONNECTED)
                    expectThat(listener.failures.get()).isEqualTo(0)
                    expectThat(listener.losses.get()).isEqualTo(0)
                } finally {
                    nextConnected.countDown()
                    client.close()
                    server.close()
                    serving.join(5_000)
                }
            }
        }
    }

    @Test
    fun `should not stay connected when the handshake completes while connect times out`() {
        ServerSocket(0).use { server ->
            val upgradeNow = CountDownLatch(1)
            val serving = thread {
                runCatching {
                    server.accept().use { socket ->
                        upgradeNow.await(5, TimeUnit.SECONDS)
                        upgrade(socket)
                        holdUntilClosed(server)
                    }
                }
            }
            val client = newClient(autoReconnect = false, target = targetOf(server), timeoutInMs = 2_000)
            val outcome = CompletableFuture<Unit>()
            val connecting = thread(start = false) {
                runCatching { client.connect() }
                    .onSuccess { outcome.complete(Unit) }.onFailure { outcome.completeExceptionally(it) }
            }
            val opening = CountDownLatch(1)
            val staleFailure = CountDownLatch(1)

            withClientLogs({ message ->
                if ("CONNECTING -> CONNECTED" in message) {
                    // OkHttp's thread is held while it opens the connection, until connect() has timed out: it then
                    // either waits for this thread or, if nothing orders them, is over
                    opening.countDown()
                    awaitUntil { connecting.state in setOf(Thread.State.BLOCKED, Thread.State.TERMINATED) }
                }
                // logged by the same thread, once it is done with the opening
                if ("failure of a stale web socket ignored" in message) staleFailure.countDown()
            }) {
                try {
                    connecting.start()
                    expectThat(awaitUntil { connecting.state == Thread.State.TIMED_WAITING }).isTrue()
                    upgradeNow.countDown()

                    expectThrows<ExecutionException> { outcome.get(20, TimeUnit.SECONDS) }
                        .get { cause }.isA<IOException>().get { cause }.isA<TimeoutException>()
                    expectThat(opening.count).isEqualTo(0)
                    expectThat(staleFailure.await(10, TimeUnit.SECONDS)).isTrue()

                    expectThat(client.state).isEqualTo(ConnectionState.DISCONNECTED)
                    expectThrows<NotConnectedException> {
                        client.sendBlocking(WampMessage.Call("msg-1", "Heartbeat", "{}"))
                    }
                } finally {
                    client.close()
                    server.close()
                    serving.join(5_000)
                }
            }
        }
    }

    @Test
    fun `should keep the listener of the open connection when connect is refused`() {
        ServerSocket(0).use { server ->
            val accepted = CompletableFuture<Socket>()
            val serving = thread {
                runCatching { accepted.complete(server.accept().also { upgrade(it) }) }
                    .onFailure { accepted.completeExceptionally(it) }
            }
            val client = newClient(autoReconnect = false, target = targetOf(server))
            val listener = RecordingListener()
            client.connect(listener)
            try {
                expectThrows<IllegalStateException> { client.connect(RecordingListener()) }

                accepted.get(5, TimeUnit.SECONDS).close()
                expectThat(listener.lost.await(5, TimeUnit.SECONDS)).isTrue()
            } finally {
                client.close()
                serving.join(5_000)
            }
        }
    }

    @Test
    fun `should not warn about the closing of a stale socket`() {
        ServerSocket(0).use { server ->
            val accepted = CompletableFuture<Socket>()
            val serving = thread {
                runCatching { accepted.complete(server.accept().also { upgrade(it) }) }
                    .onFailure { accepted.completeExceptionally(it) }
            }
            val client = newClient(autoReconnect = false, target = targetOf(server))
            val ignored = CountDownLatch(1)
            val warned = CountDownLatch(1)

            withClientLogs({ message ->
                if ("web socket closing" in message) warned.countDown()
                if ("closing of a stale web socket ignored" in message) ignored.countDown()
            }) {
                client.connect()
                client.close()

                // the server ends the closing handshake: a close frame with the status 1000
                accepted.get(5, TimeUnit.SECONDS).use { socket ->
                    sendClose(socket, 1000)
                    expectThat(ignored.await(5, TimeUnit.SECONDS)).isTrue()
                }
                expectThat(warned.count).isEqualTo(1)
                serving.join(5_000)
            }
        }
    }

    @Test
    fun `should report a connection lost when the server closes with going away`() {
        ServerSocket(0).use { server ->
            val accepted = CompletableFuture<Socket>()
            val serving = thread {
                runCatching { accepted.complete(server.accept().also { upgrade(it) }) }
                    .onFailure { accepted.completeExceptionally(it) }
            }
            val listener = RecordingListener()
            val client = newClient(autoReconnect = false, target = targetOf(server))
            client.connect(listener)

            accepted.get(5, TimeUnit.SECONDS).use { socket ->
                sendClose(socket, 1001)

                expectThat(listener.lost.await(5, TimeUnit.SECONDS)).isTrue()
                expectThat(client.state).isEqualTo(ConnectionState.DISCONNECTED)
            }
            serving.join(5_000)
            expectThat(listener.losses.get()).isEqualTo(1)
            expectThat(listener.failures.get()).isEqualTo(0)
        }
    }

    @Test
    fun `should reconnect when the server closes with going away`() {
        ServerSocket(0).use { server ->
            val previous = CompletableFuture<Socket>()
            val next = CompletableFuture<Socket>()
            val serving = thread {
                runCatching {
                    previous.complete(server.accept().also { upgrade(it) })
                    next.complete(server.accept().also { upgrade(it) })
                }
            }
            val listener = RecordingListener()
            val client = newClient(autoReconnect = true, target = targetOf(server))
            client.connect(listener)
            try {
                expectThat(listener.connected.await(5, TimeUnit.SECONDS)).isTrue()

                sendClose(previous.get(5, TimeUnit.SECONDS), 1001)

                expectThat(awaitUntil { next.isDone && client.state == ConnectionState.CONNECTED }).isTrue()
                expectThat(listener.losses.get()).isEqualTo(1)
            } finally {
                client.close()
                previous.getNow(null)?.close()
                next.getNow(null)?.close()
                server.close()
                serving.join(5_000)
            }
        }
    }

    @Test
    fun `should not report a connection lost when a replaced socket is closed with going away`() {
        ServerSocket(0).use { server ->
            val previous = CompletableFuture<Socket>()
            val next = CompletableFuture<Socket>()
            val serving = thread {
                runCatching {
                    previous.complete(server.accept().also { upgrade(it) })
                    next.complete(server.accept().also { upgrade(it) })
                }
            }
            val previousListener = RecordingListener()
            val listener = RecordingListener()
            val client = newClient(autoReconnect = false, target = targetOf(server))
            val ignored = CountDownLatch(1)

            // the end of the close, which OkHttp reports once it is done with the closing
            withClientLogs({ if ("close of a stale web socket ignored" in it) ignored.countDown() }) {
                try {
                    client.connect(previousListener)
                    client.close()
                    client.connect(listener)

                    sendClose(previous.get(5, TimeUnit.SECONDS), 1001)

                    expectThat(ignored.await(5, TimeUnit.SECONDS)).isTrue()
                    expectThat(client.state).isEqualTo(ConnectionState.CONNECTED)
                    expectThat(previousListener.losses.get()).isEqualTo(0)
                    expectThat(listener.losses.get()).isEqualTo(0)
                } finally {
                    client.close()
                    previous.getNow(null)?.close()
                    next.getNow(null)?.close()
                    serving.join(5_000)
                }
            }
        }
    }

    @Test
    fun `should neither handle nor answer a message received on a stale socket`() {
        ServerSocket(0).use { server ->
            val previous = CompletableFuture<Socket>()
            val next = CompletableFuture<Socket>()
            val serving = thread {
                runCatching {
                    previous.complete(server.accept().also { upgrade(it) })
                    next.complete(server.accept().also { upgrade(it) })
                }
            }
            val client = newClient(autoReconnect = false, target = targetOf(server))
            val handled = CopyOnWriteArrayList<String>()
            client.onAction { _, msg ->
                handled += msg.msgId
                WampMessage.CallResult(msg.msgId, "{}")
            }
            val ignored = CountDownLatch(1)

            withClientLogs({ if ("message of a stale web socket ignored" in it) ignored.countDown() }) {
                try {
                    client.connect()
                    client.close()
                    client.connect()

                    sendText(previous.get(5, TimeUnit.SECONDS), """[2,"msg-stale","Heartbeat",{}]""")
                    expectThat(awaitUntil { ignored.count == 0L || handled.isNotEmpty() }).isTrue()
                    expectThat(handled).isEmpty()

                    // the first answer on the current connection is the one to its own call
                    val current = next.get(5, TimeUnit.SECONDS)
                    sendText(current, """[2,"msg-current","Heartbeat",{}]""")
                    expectThat(readText(current)).isEqualTo("""[3,"msg-current",{}]""")
                } finally {
                    client.close()
                    previous.getNow(null)?.close()
                    next.getNow(null)?.close()
                    serving.join(5_000)
                }
            }
        }
    }

    @Test
    fun `should not answer on the current connection a call received on the previous one`() {
        ServerSocket(0).use { server ->
            val previous = CompletableFuture<Socket>()
            val next = CompletableFuture<Socket>()
            val serving = thread {
                runCatching {
                    previous.complete(server.accept().also { upgrade(it) })
                    next.complete(server.accept().also { upgrade(it) })
                }
            }
            val client = newClient(autoReconnect = false, target = targetOf(server))
            val handling = CountDownLatch(1)
            val reconnected = CountDownLatch(1)
            client.onAction { _, msg ->
                if (msg.msgId == "msg-slow") {
                    handling.countDown()
                    reconnected.await(10, TimeUnit.SECONDS)
                }
                WampMessage.CallResult(msg.msgId, "{}")
            }
            val answered = CountDownLatch(1)

            withClientLogs({ if ("[IN][CALL][RESP]" in it && "msg-slow" in it) answered.countDown() }) {
                try {
                    client.connect()
                    sendText(previous.get(5, TimeUnit.SECONDS), """[2,"msg-slow","Heartbeat",{}]""")
                    expectThat(handling.await(5, TimeUnit.SECONDS)).isTrue()
                    client.close()
                    client.connect()
                    reconnected.countDown()
                    expectThat(answered.await(5, TimeUnit.SECONDS)).isTrue()

                    // the first answer on the current connection is the one to its own call
                    val current = next.get(5, TimeUnit.SECONDS)
                    sendText(current, """[2,"msg-current","Heartbeat",{}]""")
                    expectThat(readText(current)).isEqualTo("""[3,"msg-current",{}]""")
                } finally {
                    reconnected.countDown()
                    client.close()
                    previous.getNow(null)?.close()
                    next.getNow(null)?.close()
                    serving.join(5_000)
                }
            }
        }
    }

    @Test
    fun `should not reconnect when closed during a reconnection attempt`() {
        ServerSocket(0).use { server ->
            val established = CompletableFuture<Socket>()
            val requested = CountDownLatch(1)
            val strayUpgraded = CompletableFuture<Boolean>()
            val serving = thread {
                runCatching {
                    established.complete(server.accept().also { upgrade(it) })
                    server.accept().use { stray ->
                        strayUpgraded.complete(stallThenUpgrade(stray, stallInMs = 2_500, requested))
                    }
                }.onFailure { strayUpgraded.completeExceptionally(it) }
            }
            val listener = RecordingListener()
            val client = newClient(autoReconnect = true, target = targetOf(server), timeoutInMs = 20_000)
            client.connect(listener)
            try {
                expectThat(listener.connected.await(5, TimeUnit.SECONDS)).isTrue()
                established.get(5, TimeUnit.SECONDS).close()
                expectThat(requested.await(5, TimeUnit.SECONDS)).isTrue()

                client.close()

                expectThat(strayUpgraded.get(10, TimeUnit.SECONDS)).isFalse()
                expectThat(client.state).isEqualTo(ConnectionState.DISCONNECTED)
                expectThat((client as AutoReconnectOcppWampClient).client.state)
                    .isEqualTo(ConnectionState.DISCONNECTED)
            } finally {
                client.close()
                serving.join(5_000)
            }
        }
    }

    private fun targetOf(server: ServerSocket) = Uri.of("ws://localhost:${server.localPort}/ws")

    /** Runs [OcppWampClient.connect] on its own thread; the future fails with what it throws. */
    private fun connectAsync(client: OcppWampClient, listener: ConnectionListener): CompletableFuture<Unit> {
        val outcome = CompletableFuture<Unit>()
        thread {
            runCatching { client.connect(listener) }
                .onSuccess { outcome.complete(Unit) }.onFailure { outcome.completeExceptionally(it) }
        }
        return outcome
    }

    /** Waits for [condition], for 10 s at most, and returns whether it was met. */
    private fun awaitUntil(condition: () -> Boolean): Boolean {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (!condition()) {
            if (System.nanoTime() > deadline) return false
            Thread.sleep(10)
        }
        return true
    }

    /**
     * Runs [block] while [onMessage] receives the client's log messages, on the thread that logs them: blocking there
     * holds the client at that very point, without holding the threads that log something else.
     */
    private fun withClientLogs(onMessage: (String) -> Unit, block: () -> Unit) {
        val logger = LoggerFactory.getLogger(OkHttpOcppWampClient::class.java) as Logger
        val previousLevel = logger.level
        val appender = object : UnsynchronizedAppenderBase<ILoggingEvent>() {
            override fun append(event: ILoggingEvent) = onMessage(event.formattedMessage)
        }.apply { start() }
        logger.level = Level.INFO
        logger.addAppender(appender)
        try {
            block()
        } finally {
            logger.detachAppender(appender)
            logger.level = previousLevel
            appender.stop()
        }
    }

    /** Sends [text], of 125 bytes at most, as one unmasked frame, as a server does. */
    private fun sendText(socket: Socket, text: String) {
        val payload = text.toByteArray()
        socket.getOutputStream().apply {
            write(byteArrayOf(0x81.toByte(), payload.size.toByte()) + payload)
            flush()
        }
    }

    /** Sends a close frame with the status [code] and no reason, unmasked, as a server does. */
    private fun sendClose(socket: Socket, code: Int) {
        socket.getOutputStream().apply {
            write(byteArrayOf(0x88.toByte(), 2, (code shr 8).toByte(), code.toByte()))
            flush()
        }
    }

    /** Reads one frame of a client, masked and of 125 bytes at most. */
    private fun readText(socket: Socket): String {
        socket.soTimeout = 5_000
        val input = DataInputStream(socket.getInputStream())
        input.readByte()
        val payload = ByteArray(input.readByte().toInt() and 0x7F)
        val mask = ByteArray(4).also { input.readFully(it) }
        input.readFully(payload)
        return String(ByteArray(payload.size) { (payload[it].toInt() xor mask[it % 4].toInt()).toByte() })
    }

    /**
     * Reads the upgrade request, starts the 101 answer, trickles headers for [stallInMs] so that OkHttp's read
     * timeout never fires, then ends the answer as a valid upgrade. [requested] is released once the request is read.
     *
     * @return true if the upgrade was answered in full, false if the client dropped the connection while it stalled
     */
    private fun stallThenUpgrade(
        socket: Socket,
        stallInMs: Long,
        requested: CountDownLatch = CountDownLatch(1)
    ): Boolean {
        val key = readUpgradeKey(socket)
        requested.countDown()
        val out = socket.getOutputStream()
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(stallInMs)
        return try {
            out.write("HTTP/1.1 101 Switching Protocols\r\n".toByteArray())
            while (System.nanoTime() < deadline) {
                out.write("X-Stall: 1\r\n".toByteArray())
                out.flush()
                Thread.sleep(100)
            }
            out.write(upgradeHeaders(key).toByteArray())
            out.flush()
            true
        } catch (e: IOException) {
            false
        }
    }

    private fun upgrade(socket: Socket) {
        val key = readUpgradeKey(socket)
        socket.getOutputStream().apply {
            write("HTTP/1.1 101 Switching Protocols\r\n${upgradeHeaders(key)}".toByteArray())
            flush()
        }
    }

    private fun readUpgradeKey(socket: Socket): String {
        val input = socket.getInputStream()
        val lines = generateSequence {
            val line = StringBuilder()
            while (!line.endsWith("\r\n")) {
                val b = input.read()
                if (b < 0) return@generateSequence null
                line.append(b.toChar())
            }
            line.removeSuffix("\r\n").toString()
        }.takeWhile { it.isNotEmpty() }.toList()
        return lines.first { it.startsWith("Sec-WebSocket-Key:", ignoreCase = true) }
            .substringAfter(':').trim()
    }

    private fun upgradeHeaders(key: String): String {
        val accept = Base64.getEncoder().encodeToString(
            MessageDigest.getInstance("SHA-1").digest((key + WEBSOCKET_GUID).toByteArray())
        )
        return "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: $accept\r\n" +
            "Sec-WebSocket-Protocol: ${OCPP_1_6.subprotocol}\r\n\r\n"
    }

    private fun holdUntilClosed(server: ServerSocket) {
        while (!server.isClosed) {
            Thread.sleep(50)
        }
    }

    /**
     * Accepts the connection and trickles response headers without ever ending them, so OkHttp's read timeout
     * never fires and only the client's own connection timeout can end the attempt.
     */
    private fun stallHandshake(server: ServerSocket) {
        runCatching {
            server.accept().use { socket ->
                val out = socket.getOutputStream()
                out.write("HTTP/1.1 101 Switching Protocols\r\n".toByteArray())
                while (!server.isClosed) {
                    out.write("X-Stall: 1\r\n".toByteArray())
                    out.flush()
                    Thread.sleep(100)
                }
            }
        }
    }

    private fun newClient(autoReconnect: Boolean, target: Uri = this.target, timeoutInMs: Long = 5_000) =
        OcppWampClient.newClient(target, "chargepoint1", OCPP_1_6, timeoutInMs, autoReconnect = autoReconnect)

    private class RecordingListener(expectedFailureCount: Int = 1) : ConnectionListener {
        val failures = AtomicInteger()
        val losses = AtomicInteger()
        val lastFailure = AtomicReference<Throwable>()
        val expectedFailures = CountDownLatch(expectedFailureCount)
        val connected = CountDownLatch(1)
        val lost = CountDownLatch(1)

        override fun onConnected() {
            connected.countDown()
        }

        override fun onConnectionFailure(t: Throwable) {
            failures.incrementAndGet()
            lastFailure.set(t)
            expectedFailures.countDown()
        }

        override fun onConnectionLost(t: Throwable?) {
            losses.incrementAndGet()
            lost.countDown()
        }
    }

    private companion object {
        const val WEBSOCKET_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
    }
}
