package com.tracelink.dnp.sdk.context.transport.js;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.HttpResponse;
import com.tracelink.dnp.api.context.transport.rx.HttpsClientRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.polyglot.js.Promise;
import com.tracelink.dnp.sdk.context.transport.rx.HttpsClientRxImpl;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Map;
import java.util.Optional;

@JsClass(displayName = "HttpsClient")
public class HttpsClientJs {

    private final HttpsClientRx delegate;
    private final PolyglotInterop jsJava;

    /**
     * Construct a HttpsClientJs.
     *
     * @param delegate  - RX Delegate
     * @param jsJava    - JS to Java Translator (for standard objects)
     */
    public HttpsClientJs(HttpsClientRx delegate, PolyglotInterop jsJava) {
        this.delegate = delegate;
        this.jsJava = jsJava;
    }

    /**
     * Copy-construct a HttpsClientJs.
     *
     * @param clientJs - existing HttpsClientJs
     * @param logger   - context logger
     * @param context  - DNP context
     */
    public HttpsClientJs(HttpsClientJs clientJs, ContextLogger logger, DnpContextRx context) {
        this.delegate = new HttpsClientRxImpl(clientJs.delegate, logger, context);
        this.jsJava = clientJs.jsJava;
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
            returnType = @JsReturnType(type = Promise.class,
                    genericType = HttpResponseJs.class,
                    description = "Promise containing HTTPS Response"))
    @HostAccess.Export
    public Value post(String host, String path, TLJsonObject data) {
        return post(host, path, data, null);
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
            returnType = @JsReturnType(type = Promise.class,
                    genericType = HttpResponseJs.class,
                    description = "Promise containing HTTPS Response"))
    @HostAccess.Export
    public Value post(String host, String path, TLJsonObject data, TLJsonObject headers) {
        Map<String, Object> javaHeaders = Optional.ofNullable(headers)
                .map(TLJsonObject::getMap)
                .orElseGet(Maps::newHashMap);

        Single<HttpResponse> javaResult = delegate.post(host, path, data, javaHeaders);
        return jsJava.toAsyncObject(javaResult.map(HttpResponseJs::fromJavaHttpResponse));
    }
}