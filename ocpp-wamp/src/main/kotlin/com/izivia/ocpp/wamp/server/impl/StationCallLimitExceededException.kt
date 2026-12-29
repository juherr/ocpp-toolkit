package com.izivia.ocpp.wamp.server.impl

import java.util.concurrent.RejectedExecutionException

/**
 * The `cause` of the `TRANSPORT_ERROR` event reported when a charging station sends a CALL while it already has
 * [OcppWampServerSettings.maxCallsPerStation] calls running or queued. It tells a station that does not wait for its
 * answers from a saturated calls executor, whose event has the exception of the executor itself as its cause.
 */
class StationCallLimitExceededException internal constructor(message: String) : RejectedExecutionException(message)
