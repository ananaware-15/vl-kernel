package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.HttpResponse;
import com.tracelink.dnp.api.context.transport.rx.HttpsClientRx;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.js.JsJava;
import com.tracelink.dnp.sdk.context.js.JsPromise;
import com.tracelink.dnp.sdk.context.transport.js.HttpResponseJs;
import com.tracelink.dnp.sdk.context.transport.rx.HttpsClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Map;

@JsClass(displayName = "HttpsClient")
public class HttpsClientJs {

    private final HttpsClientRx delegate;
    private final JsJava jsJava;
    private final JsWrapper jsWrapper;

    /**
     * Construct a HttpsClientJs.
     *
     * @param delegate  - RX Delegate
     * @param jsJava    - JS to Java Translator (for standard objects)
     * @param jsWrapper - JS to Java Translator (mainly for async objects such as Promise/Single)
     */
    public HttpsClientJs(HttpsClientRx delegate, JsJava jsJava, JsWrapper jsWrapper) {
        this.delegate = delegate;
        this.jsJava = jsJava;
        this.jsWrapper = jsWrapper;
    }

    /**
     * Copy-construct a HttpsClientJs.
     *
     * @param clientJs - existing HttpsClientJs
     * @param logger   - context logger
     */
    public HttpsClientJs(HttpsClientJs clientJs, ContextLogger logger) {
        this.delegate = new HttpsClientRxImpl(clientJs.delegate, logger);
        this.jsJava = clientJs.jsJava;
        this.jsWrapper = clientJs.jsWrapper;
    }

    /**
     * Submit an HTTPS request using the POST method.
     *
     * @param host - host/domain
     * @param path - URL path
     * @param data - request data
     * @return HTTPS response
     */
    @JsFunction(description = "Submit an HTTPS request using the POST method.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "host",
                            description = "Host"),
                    @JsParameter(type = String.class,
                            name = "path",
                            description = "Path"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "data",
                            description = "Data")
            },
            returnType = @JsReturnType(type = JsPromise.class,
                    genericType = HttpResponseJs.class,
                    description = "Promise containing HTTPS Response"))
    @HostAccess.Export
    public Value post(String host, String path, JsonObject data) {
        return post(host, path, data, new JsonObject());
    }

    /**
     * Submit an HTTPS request using the POST method and custom headers.
     *
     * @param host    - host/domain
     * @param path    - URL path
     * @param data    - request data
     * @param headers - custom HTTP headers
     * @return HTTPS response
     */
    @JsFunction(description = "Submit an HTTPS request using the POST method and custom headers.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "host",
                            description = "Host"),
                    @JsParameter(type = String.class,
                            name = "path",
                            description = "Path"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "data",
                            description = "Data"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "headers",
                            description = "Custom headers")
            },
            returnType = @JsReturnType(type = JsPromise.class,
                    genericType = HttpResponseJs.class,
                    description = "Promise containing HTTPS Response"))
    @HostAccess.Export
    public Value post(String host, String path, JsonObject data, JsonObject headers) {
        com.tracelink.dnp.utils.parser.JsonObject javaData =
                com.tracelink.dnp.utils.parser.JsonObject.of(data.getMap());
        Map<String, Object> javaHeaders = headers.getMap();

        Single<HttpResponse> javaResult;
        if (javaHeaders == null) { // call POST API without custom headers
            javaResult = delegate.post(host, path, javaData);
        } else { // call POST API with custom headers
            javaResult = delegate.post(host, path, javaData, javaHeaders);
        }
        return jsJava.toPromiseJson(javaResult.map(HttpResponseJs::fromJavaHttpResponse));
    }
}