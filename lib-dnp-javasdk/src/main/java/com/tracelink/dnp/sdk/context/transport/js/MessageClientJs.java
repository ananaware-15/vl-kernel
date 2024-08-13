package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.js.Promise;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnum;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnumValue;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.JsTimeUnit;
import com.tracelink.dnp.sdk.models.js.JsVoid;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

@JsClass(displayName = "MessageClient")
public class MessageClientJs {

    private final MessageClientRx delegate;
    private final PolyglotInterop jsJava;

    MessageClientJs(MessageClientRx delegate, PolyglotInterop jsJava) {
        this.delegate = delegate;
        this.jsJava = jsJava;
    }

    MessageClientJs(MessageClientJs clientJs, Headers headers, ContextLogger logger) {
        this.delegate = new MessageClientRxImpl(clientJs.delegate, headers, logger);
        this.jsJava = clientJs.jsJava;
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
            returnType = @JsReturnType(type = Promise.class, genericType = JsVoid.class))
    @HostAccess.Export
    public Value publishFact(String messageType, JsonObject payload) {
        var result = delegate.publishFact(messageType, new GenericTLObject(payload.getMap()));
        return jsJava.toAsyncEmpty(result);
    }

    /**
     * Publish a fact message to the current environment with MessageOptions.
     * Cannot be called from message handlers.
     *
     * @param messageType       - Message Type of payload
     * @param payload           - Payload to publish
     * @param messageOptions    - MessageOptions for publishing
     * @return Completable will indicate successful publishing of message or error
     */
    @JsFunction(description = "Publish a fact message to the current environment with MessageOptions. "
            + "Cannot be called from message handlers.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "messageType",
                            description = "Message Type of payload"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "payload",
                            description = "Payload to publish"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "messageOptions",
                            description = "MessageOptions for publishing")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsVoid.class))
    @HostAccess.Export
    public Value publishFact(String messageType, JsonObject payload, JsonObject messageOptions) {
        MessageOptions options = messageOptions.mapTo(MessageOptions.class);
        var result = delegate.publishFact(messageType, new GenericTLObject(payload.getMap()), options);
        return jsJava.toAsyncEmpty(result);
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
            returnType = @JsReturnType(type = Promise.class, genericType = JsVoid.class))
    @HostAccess.Export
    public Value startMessageProcessing(String messageType, JsonObject payload, String messageService) {
        var result = delegate.startMessageProcessing(messageType,
                new GenericTLObject(payload.getMap()), messageService);
        return jsJava.toAsyncEmpty(result);
    }

    /**
     * Cannot be called from message handlers.
     * Publish a V2 message to a Decider, Activity, or Message Flow handler with MessageOptions.
     *
     * @param messageType       Message Type of payload
     * @param messageService    Target message service
     * @param payload           Payload to publish
     * @param messageOptions    MessageOptions for request
     * @return Completable will indicate successful publishing of message or error
     */
    @JsFunction(description = "Cannot be called from message handlers. "
            + "Publish a V2 message to a Decider, Activity, or Message Flow handler with MessageOptions.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "messageType",
                            description = "Message Type of payload"),
                    @JsParameter(type = String.class,
                            name = "messageService",
                            description = "Target message service"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "payload",
                            description = "Payload to publish"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "messageOptions",
                            description = "MessageOptions to include with request")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsVoid.class))
    @HostAccess.Export
    public Value sendRequest(String messageType, String messageService, JsonObject payload, JsonObject messageOptions) {
        MessageOptions options = messageOptions.mapTo(MessageOptions.class);
        return jsJava.toAsyncEmpty(
                delegate.sendRequest(messageType, messageService, new GenericTLObject(payload.getMap()), options));
    }

    /**
     * Cannot be called from message handlers.
     * Publish a V2 message to a Decider, Activity, or Message Flow handler.
     *
     * @param messageType    Message Type of payload
     * @param messageService Target message service
     * @param payload        Payload to publish
     * @return Completable will indicate successful publishing of message or error
     */
    @JsFunction(description = "Cannot be called from message handlers. "
            + "Publish a V2 message to a Decider, Activity, or Message Flow handler.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "messageType",
                            description = "Message Type of payload"),
                    @JsParameter(type = String.class,
                            name = "messageService",
                            description = "Target message service"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "payload",
                            description = "Payload to publish")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsVoid.class))
    @HostAccess.Export
    public Value sendRequest(String messageType, String messageService, JsonObject payload) {
        return jsJava.toAsyncEmpty(
                delegate.sendRequest(messageType, messageService, new GenericTLObject(payload.getMap())));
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
            returnType = @JsReturnType(type = Promise.class, genericType = JsVoid.class))
    @HostAccess.Export
    public Value submitMessageTimer(String timerName, String messageType, JsonObject payload, long msUntilExecute) {
        var result = delegate.submitMessageTimer(timerName, messageType, new GenericTLObject(payload.getMap()),
                msUntilExecute);
        return jsJava.toAsyncEmpty(result);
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
                    @JsParameter(type = int.class,
                            name = "interval",
                            description = "How many of intervalType to wait before repeating the message"),
                    @JsParameter(type = JsTimeUnit.class,
                            name = "intervalType",
                            description = "Unit of measure for the interval to repeat the message on")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsVoid.class))
    @HostAccess.Export
    public Value submitRecurringMessageTimer(String timerName, String messageType, JsonObject payload,
                                             long msUntilExecute,
                                             int interval, String intervalType) {
        var result = delegate.submitRecurringMessageTimer(timerName, messageType, new GenericTLObject(payload.getMap()),
                msUntilExecute, interval, JsTimeUnit.convert(intervalType));
        return jsJava.toAsyncEmpty(result);
    }

    /**
     * Cancels a previously submitted message timer.
     *
     * @param timerName Name of the timer being canceled
     * @return Completable will indicate successful canceling of message timer
     */
    @JsFunction(description = "Cancels a previously submitted message timer. ",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "timerName",
                            description = "Name of the timer being canceled")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsVoid.class))
    @HostAccess.Export
    public Value cancelMessageTimer(String timerName) {
        var result = delegate.cancelMessageTimer(timerName);
        return jsJava.toAsyncEmpty(result);
    }

    @JsFunction(description = "Returns the Configured MPF version.",
            parameters = {},
            returnType = @JsReturnType(
                    type = MPFVersionJs.class,
                    description = "The configured MPF version."))
    @HostAccess.Export
    public String getMpfVersion() {
        return delegate.getMpfVersion().name();
    }

    @JsEnum(displayName = "MPFVersion",
            values = {
                    @JsEnumValue(name = "V1", value = "V1"),
                    @JsEnumValue(name = "V2", value = "V2")
            })
    private static class MPFVersionJs {
    }
}
