package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

/**
 * Base class for Javascript clients
 */
public abstract class JsClient {
    private final DnpContextJs.CreatePromiseFunction createPromiseFunction;

    /**
     * Initializes JsClient
     * @param createPromiseFunction - The create promise function.
     */
    public JsClient(DnpContextJs.CreatePromiseFunction createPromiseFunction) {
        this.createPromiseFunction = createPromiseFunction;
    }

    /**
     * Converts Single result to Value.
     * @param result - The result
     * @param <T> - Object type.
     * @return - Encoded javascript promise.
     */
    protected <T> Value toPromiseJson(Single<T> result) {
        Single<String> encodedResult = Json.encode(result).toSingle();
        JsPromiseJson executor = new JsPromiseJson(encodedResult);
        return createPromiseFunction.create(executor);
    }
}
