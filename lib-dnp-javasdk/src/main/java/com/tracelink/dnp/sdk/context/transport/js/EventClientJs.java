package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.polyglot.js.Promise;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.JsHeadersOverride;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

@JsClass(displayName = "EventClient")
public class EventClientJs {

    private final EventClientRx delegate;
    private final PolyglotInterop jsJava;

    EventClientJs(EventClientRx delegate, PolyglotInterop jsJava) {
        this.delegate = delegate;
        this.jsJava = jsJava;
    }

    EventClientJs(EventClientJs clientJs, Headers headers, ContextLogger logger) {
        this.delegate = new EventClientRxImpl(clientJs.delegate, headers, logger);
        this.jsJava = clientJs.jsJava;
    }

    /**
     * Send an event and receive the response.
     *
     * @param eventName - Name of event
     * @param data      - Event data
     * @return A Promise of the response
     */
    @JsFunction(description = "Send an event and receive the response",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "eventName",
                            description = "Name of the event to which to send the data"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "data",
                            description = "Data to send")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = GenericTLObject.class,
                    description = "Event response"))
    @HostAccess.Export
    public Value send(String eventName, TLJsonObject data) {
        String json = data.toString();
        Single<String> sendResult = delegate.send(eventName, json);
        return jsJava.toAsyncObjectFromJson(sendResult);
    }

    /**
     * Send an event and receive the response.
     *
     * @param eventName         - Name of event
     * @param data              - Event data
     * @param headersOverride   - Object containing fields that can be overridden in header
     * @return A Promise of the response
     */
    @JsFunction(description = "Send an event and receive the response",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "eventName",
                            description = "Name of the event to which to send the data"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "data",
                            description = "Data to send"),
                    @JsParameter(type = JsHeadersOverride.class,
                            name = "headersOverride",
                            description = "Object containing fields that can be overridden in header")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = GenericTLObject.class,
                    description = "Event response"))
    @HostAccess.Export
    public Value send(String eventName,
                      TLJsonObject data,
                      TLJsonObject headersOverride) {
        String json = data.toString();
        Single<String> sendResult = headersOverride.mapTo(EventClientRx.HeadersOverride.class)
                .toSingle()
                .flatMap(override -> delegate.send(eventName, json, override));
        return jsJava.toAsyncObjectFromJson(sendResult);
    }

    /**
     * Send an event and receive the response.
     *
     * @param eventName - Name of event
     * @param appName   - Target application name
     * @param data      - Event data
     * @return A Promise of the response
     */
    @JsFunction(description = "Send an event and receive the response",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "eventName",
                            description = "Name of the event to which to send the data"),
                    @JsParameter(type = String.class,
                            name = "appName",
                            description = "Name of the application to which to send the event"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "data",
                            description = "Data to send")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = GenericTLObject.class,
                    description = "Event response"))
    @HostAccess.Export
    public Value send(String eventName, String appName, TLJsonObject data) {
        String json = data.toString();
        Single<String> sendResult = delegate.send(eventName, appName, json);
        return jsJava.toAsyncObjectFromJson(sendResult);
    }

    /**
     * Send an event and receive the response.
     *
     * @param eventName         - Name of event
     * @param appName           - Target application name
     * @param data              - Event data
     * @param headersOverride   - Object containing fields that can be overridden in header
     * @return A Promise of the response
     */
    @JsFunction(description = "Send an event and receive the response",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "eventName",
                            description = "Name of the event to which to send the data"),
                    @JsParameter(type = String.class,
                            name = "appName",
                            description = "Name of the application to which to send the event"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "data",
                            description = "Data to send"),
                    @JsParameter(type = JsHeadersOverride.class,
                            name = "headersOverride",
                            description = "Object containing fields that can be overridden in header")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = GenericTLObject.class,
                    description = "Event response"))
    @HostAccess.Export
    public Value send(String eventName,
                      String appName,
                      TLJsonObject data,
                      TLJsonObject headersOverride) {
        String json = data.toString();
        Single<String> sendResult = headersOverride.mapTo(EventClientRx.HeadersOverride.class)
                .toSingle()
                .flatMap(override -> delegate.send(eventName, appName, json, override));
        return jsJava.toAsyncObjectFromJson(sendResult);
    }

    /**
     * Broadcast an event.
     *
     * @param eventName - Name of event
     * @param appName   - Target application name
     * @param data      - Event data
     * @return An empty Promise
     */
    @JsFunction(description = "Broadcast an event",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "eventName",
                            description = "Name of the event to which to send the data"),
                    @JsParameter(type = String.class,
                            name = "appName",
                            description = "Name of the application to which to send the event"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "data",
                            description = "Data to send")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = Void.class,
                    description = "Broadcast result"))
    @HostAccess.Export
    public Value broadcast(String eventName, String appName, TLJsonObject data) {
        String json = data.toString();
        Completable result = delegate.broadcast(eventName, appName, json);
        return jsJava.toAsyncEmpty(result);
    }

    /**
     * Broadcast an event.
     *
     * @param eventName         - Name of event
     * @param appName           - Target application name
     * @param data              - Event data
     * @param headersOverride   - Object containing fields that can be overridden in header
     * @return An empty Promise
     */
    @JsFunction(description = "Broadcast an event",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "eventName",
                            description = "Name of the event to which to send the data"),
                    @JsParameter(type = String.class,
                            name = "appName",
                            description = "Name of the application to which to send the event"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "data",
                            description = "Data to send"),
                    @JsParameter(type = JsHeadersOverride.class,
                            name = "headersOverride",
                            description = "Object containing fields that can be overridden in header")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = Void.class,
                    description = "Broadcast result"))
    @HostAccess.Export
    public Value broadcast(String eventName,
                           String appName,
                           TLJsonObject data,
                           TLJsonObject headersOverride) {
        String json = data.toString();
        Completable result = headersOverride.mapTo(EventClientRx.HeadersOverride.class)
                .toSingle()
                .flatMapCompletable(override -> delegate.broadcast(eventName, appName, json, override));
        return jsJava.toAsyncEmpty(result);
    }
}
