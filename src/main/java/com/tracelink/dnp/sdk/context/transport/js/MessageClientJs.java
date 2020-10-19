package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.js.JsCompletable;
import com.tracelink.dnp.sdk.context.js.JsJava;
import com.tracelink.dnp.sdk.context.js.JsPromise;
import com.tracelink.dnp.sdk.handlers.events.js.GenericTLObject;
import io.reactivex.Completable;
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
        return createPromise(result);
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
        return createPromise(result);
    }

    private Value createPromise(Completable result) {
        JsPromise executor = new JsCompletable(result);
        return jsJava.createPromise((executor));
    }
}
