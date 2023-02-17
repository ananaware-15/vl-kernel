package com.tracelink.dnp.sdk.context.https.js;

import com.tracelink.dnp.api.context.https.HttpResponse;
import com.tracelink.dnp.api.context.https.rx.HttpsClientRx;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.context.js.JsJava;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Map;

@JsClass(displayName = "HttpsClient")
public class HttpsClientJs {

    private final HttpsClientRx delegate;
    private final JsJava jsJava;

    /**
     * Construct a HttpsClientJs.
     *
     * @param delegate - RX Delegate
     * @param jsJava   - JS to Java Translator
     */
    public HttpsClientJs(HttpsClientRx delegate, JsJava jsJava) {
        this.delegate = delegate;
        this.jsJava = jsJava;
    }

    @HostAccess.Export
    public Value post(String host, String path, JsonObject data) {
        com.tracelink.dnp.utils.parser.JsonObject tlData =
                com.tracelink.dnp.utils.parser.JsonObject.of(data.getMap());

        Single<HttpResponse> result = delegate.post(host, path, tlData);
        return jsJava.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value post(String host, String path, JsonObject data, JsonObject headers) {
        com.tracelink.dnp.utils.parser.JsonObject tlData =
                com.tracelink.dnp.utils.parser.JsonObject.of(data.getMap());

        Map<String, Object> tlHeaders = headers.getMap();

        Single<HttpResponse> result = delegate.post(host, path, tlData, tlHeaders);
        return jsJava.toPromiseJson(result);
    }
}
