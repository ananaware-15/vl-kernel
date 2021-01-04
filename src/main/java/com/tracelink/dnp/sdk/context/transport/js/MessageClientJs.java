package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.js.JsJava;
import com.tracelink.dnp.sdk.models.GenericTLObject;

import io.vertx.core.json.JsonObject;

import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

public class MessageClientJs {

    private final MessageClientRx delegate;
    private final JsJava jsJava;

    MessageClientJs(MessageClientRx delegate, JsJava jsJava) {
        this.delegate = delegate;
        this.jsJava = jsJava;
    }

    /**
     * Publish a fact message to the current environment.
     * Cannot be called from message handlers.
     *
     * @param messageType - Message Type of payload
     * @param payload     - Payload to publish
     * @return Completable will indicate successful publishing of message or error
     */
    @JsFunction(description = "Publish a fact message to the current environment. "
            + "Cannot be called from message handlers.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "messageType",
                            description = "Message Type of payload"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "payload",
                            description = "Payload to publish")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public Value publishFact(String messageType, JsonObject payload) {
        var result = delegate.publishFact(messageType, new GenericTLObject(payload.getMap()));
        return jsJava.toCompletable(result);
    }

    /**
     * Publish a message to start a message processing in the current environment.
     * Cannot be called from message handlers.
     *
     * @param messageType    - Message Type of payload
     * @param payload        - Payload to publish
     * @param messageService - Target message service
     * @return Completable will indicate successful publishing of message or error
     */
    @JsFunction(description = "Publish a message to start a message processing in the current environment. "
            + "Cannot be called from message handlers.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "messageType",
                            description = "Message Type of payload"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "payload",
                            description = "Payload to publish"),
                    @JsParameter(type = String.class,
                            name = "messageService",
                            description = "Target message service")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public Value startMessageProcessing(String messageType, JsonObject payload, String messageService) {
        var result = delegate.startMessageProcessing(messageType,
                new GenericTLObject(payload.getMap()), messageService);
        return jsJava.toCompletable(result);
    }

    /**
     * Cannot be called from message handlers.
     * Submits a timer to publish a fact at a later time.
     *
     * @param timerName      Name of the timer being submitted
     * @param messageType    Message Type of payload
     * @param payload        Payload to publish
     * @param msUntilExecute Time in milliseconds until the timer executes
     * @return Completable will indicate successful publishing of message or error
     */
    @JsFunction(description = "Cannot be called from message handlers. "
            + "Submits a timer to publish a fact at a later time.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "timerName",
                            description = "Name of the timer being submitted"),
                    @JsParameter(type = String.class,
                            name = "messageType",
                            description = "Message Type of payload"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "payload",
                            description = "Payload to publish"),
                    @JsParameter(type = long.class,
                            name = "msUntilExecute",
                            description = "Time in milliseconds until the timer executes")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public Value submitMessageTimer(String timerName, String messageType, JsonObject payload, long msUntilExecute) {
        var result = delegate.submitMessageTimer(timerName, messageType, new GenericTLObject(payload.getMap()),
                msUntilExecute);
        return jsJava.toCompletable(result);
    }

    /**
     * Cannot be called from message handlers.
     * Submits a timer to publish a fact at a later time, then repeat the message indefinitely at a set interval.
     *
     * @param timerName      Name of the timer being submitted
     * @param messageType    Message Type of payload
     * @param payload        Payload to publish
     * @param msUntilExecute Time in milliseconds until the timer executes
     * @param intervalType   Unit of measure for the interval to repeat the message on
     * @param interval       How many of intervalType to wait before repeating the message
     * @return Completable will indicate successful publishing of message or error
     */
    @JsFunction(description = "Submits a timer to publish a fact at a later time. "
            + "Cannot be called from message handlers.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "timerName",
                            description = "Name of the timer being submitted"),
                    @JsParameter(type = String.class,
                            name = "messageType",
                            description = "Message Type of payload"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "payload",
                            description = "Payload to publish"),
                    @JsParameter(type = long.class,
                            name = "msUntilExecute",
                            description = "Time in milliseconds until the timer executes"),
                    @JsParameter(type = MessageClientRx.TimerIntervalType.class,
                            name = "intervalType",
                            description = "Unit of measure for the interval to repeat the message on"),
                    @JsParameter(type = int.class,
                            name = "interval",
                            description = "How many of intervalType to wait before repeating the message")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public Value submitRecurringMessageTimer(String timerName, String messageType, JsonObject payload,
                                             long msUntilExecute,
                                             MessageClientRx.TimerIntervalType intervalType, int interval) {
        var result = delegate.submitRecurringMessageTimer(timerName, messageType, new GenericTLObject(payload.getMap()),
                msUntilExecute, intervalType, interval);
        return jsJava.toCompletable(result);
    }
}
