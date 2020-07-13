package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.sdk.context.js.DnpContextJsImpl.CreatePromiseFunction;
import com.tracelink.dnp.sdk.context.js.JsPromise;
import com.tracelink.dnp.sdk.context.js.JsPromiseImpl;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.graalvm.polyglot.Value;

import java.util.Map;

public class EventClientJsImpl {

    private final EventClientRx delegate;
    private final CreatePromiseFunction createPromiseFunction;

    EventClientJsImpl(EventClientRx delegate, CreatePromiseFunction createPromiseFunction) {
        this.delegate = delegate;
        this.createPromiseFunction = createPromiseFunction;
    }

    /**
     * Send an event and receive the response.
     *
     * @param eventName - Name of event
     * @param data      - Event data
     * @return A Promise of the response
     */
    public Value send(String eventName, Value data) {
        String json = Json.encode(data.as(Map.class));
        Single<String> sendResult = delegate.send(eventName, json);
        return createPromise(sendResult);
    }

    /**
     * Send an event and receive the response.
     *
     * @param eventName - Name of event
     * @param appName   - Target application name
     * @param data      - Evebt data
     * @return A Promise of the response
     */
    public Value send(String eventName, String appName, Value data) {
        String json = Json.encode(data.as(Map.class));
        Single<String> sendResult = delegate.send(eventName, appName, json);
        return createPromise(sendResult);
    }

    private Value createPromise(Single<String> sendResult) {
        JsPromise executor = new JsPromiseImpl(sendResult);
        return createPromiseFunction.create(executor);
    }
}
