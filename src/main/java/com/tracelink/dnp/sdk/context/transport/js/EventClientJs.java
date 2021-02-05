package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.sdk.context.js.JsJava;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

public class EventClientJs {

    private final EventClientRx delegate;
    private final JsJava jsJava;

    EventClientJs(EventClientRx delegate, JsJava jsJava) {
        this.delegate = delegate;
        this.jsJava = jsJava;
    }

    /**
     * Send an event and receive the response.
     *
     * @param eventName - Name of event
     * @param data      - Event data
     * @return A Promise of the response
     */
    @HostAccess.Export
    public Value send(String eventName, JsonObject data) {
        String json = data.encode();
        Single<String> sendResult = delegate.send(eventName, json);
        return jsJava.toPromiseJsonFromString(sendResult);
    }

    /**
     * Send an event and receive the response.
     *
     * @param eventName - Name of event
     * @param appName   - Target application name
     * @param data      - Event data
     * @return A Promise of the response
     */
    @HostAccess.Export
    public Value send(String eventName, String appName, JsonObject data) {
        String json = data.encode();
        Single<String> sendResult = delegate.send(eventName, appName, json);
        return jsJava.toPromiseJsonFromString(sendResult);
    }
}
