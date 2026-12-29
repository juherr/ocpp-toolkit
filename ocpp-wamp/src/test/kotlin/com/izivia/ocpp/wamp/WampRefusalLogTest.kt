package com.izivia.ocpp.wamp

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.izivia.ocpp.CSOcppId
import com.izivia.ocpp.OcppVersion.OCPP_1_6
import com.izivia.ocpp.wamp.messages.WampMessage
import com.izivia.ocpp.wamp.messages.WampMessageMeta
import com.izivia.ocpp.wamp.server.ConnectionAuthorizer
import com.izivia.ocpp.wamp.server.OcppWampServer
import com.izivia.ocpp.wamp.server.OcppWampServerHandler
import com.izivia.ocpp.wamp.server.asServer
import com.izivia.ocpp.wamp.server.impl.UndertowOcppWampServer
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
import strikt.api.expect
import strikt.api.expectThat
import strikt.assertions.contains
import strikt.assertions.hasSize
import strikt.assertions.isEqualTo
import strikt.assertions.isNull
import strikt.assertions.single

/**
 * The line logged for a refused station: a warning when its id was lowercased for the admission callbacks, since an
 * application keyed by the ids as sent then refuses all its stations, and an info otherwise.
 */
class WampRefusalLogTest {

    @Test
    fun `refusal by the authorizer of a mixed-case id warns that the callbacks received it lowercased`() {
        val (status, refusals) = refusalsOf("CS01", authorizer = { it.ocppId == "CS01" })

        expectThat(status).isEqualTo(401)
        expectThat(refusals).single().and {
            get { level }.isEqualTo(Level.WARN)
            get { formattedMessage }.contains("[CS01]").contains("not authorized").contains(LOWERCASED)
        }
    }

    @Test
    fun `refusal by accept of a mixed-case id warns that the callbacks received it lowercased`() {
        val (status, refusals) = refusalsOf("CS01", accept = { it == "CS01" })

        expectThat(status).isEqualTo(404)
        expectThat(refusals).single().and {
            get { level }.isEqualTo(Level.WARN)
            get { formattedMessage }.contains("[CS01]").contains("no handler accepts it").contains(LOWERCASED)
        }
    }

    @Test
    fun `refusal of a lowercase id stays an info that does not mention the case`() {
        val (_, byAuthorizer) = refusalsOf("cs01", authorizer = { false })
        val (_, byAccept) = refusalsOf("cs01", accept = { false })

        val refusals = byAuthorizer + byAccept
        expectThat(refusals).hasSize(2)
        expect {
            refusals.forEach {
                that(it.level).isEqualTo(Level.INFO)
                that(it.formattedMessage).not().contains(LOWERCASED)
            }
        }
    }

    @Test
    fun `warning about a lowercased id escapes the id`() {
        // U+200C (zero width non-joiner), a format character that is not refused before the callbacks
        val (_, refusals) = refusalsOf("CS%E2%80%8C01", accept = { false })

        expectThat(refusals).single().and {
            get { level }.isEqualTo(Level.WARN)
            get { formattedMessage }.contains("[CS\\u200c01]").not().contains("\u200C")
        }
    }

    @Test
    fun `warning about a lowercased id holds no credentials`() {
        val credentials = basicAuthorization("CS01", PASSWORD)
        val (_, refusals) = refusalsOf("CS01", credentials, authorizer = { false })

        expectThat(refusals).single().and {
            get { level }.isEqualTo(Level.WARN)
            get { formattedMessage }.not().contains(PASSWORD)
            get { formattedMessage }.not().contains(credentials.second.removePrefix("Basic "))
            get { throwableProxy }.isNull()
        }
    }

    /** The status of one refused handshake, and the "connection refused" events the server logged for it. */
    private fun refusalsOf(
        ocppId: CSOcppId,
        vararg headers: Pair<String, String>,
        authorizer: ConnectionAuthorizer = ConnectionAuthorizer.ALLOW_ALL,
        accept: (CSOcppId) -> Boolean = { true },
    ): Pair<Int?, List<ILoggingEvent>> {
        val port = getFreePort()
        val wamp = OcppWampServer.newServer(setOf(OCPP_1_6), authorizer = authorizer)
        wamp.register(object : OcppWampServerHandler {
            override fun accept(ocppId: CSOcppId): Boolean = accept(ocppId)
            override fun onAction(meta: WampMessageMeta, msg: WampMessage): WampMessage? = null
        })
        val logger = LoggerFactory.getLogger(UndertowOcppWampServer::class.java) as Logger
        val appender = ListAppender<ILoggingEvent>().apply { start() }
        val server = wamp.asServer(port).start()
        logger.addAppender(appender)
        try {
            // the refusal is logged before the handshake is answered
            val status = handshake(port, ocppId, *headers).status
            return status to appender.list.filter { it.formattedMessage.contains("connection refused") }
        } finally {
            logger.detachAppender(appender)
            appender.stop()
            server.stop()
        }
    }

    private companion object {
        const val PASSWORD = "passwordString-1234"
        const val LOWERCASED = "the admission callbacks received the id lowercased"
    }
}
