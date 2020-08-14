package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

/**
 * class for transforming results to Javascript promises.
 */
public class JsPromisify {
    private final DnpContextJs.CreatePromiseFunction createPromiseFunction;

    /**
     * Initializes JsPromisify
     * @param createPromiseFunction - The create promise function.
     */
    public JsPromisify(DnpContextJs.CreatePromiseFunction createPromiseFunction) {
        this.createPromiseFunction = createPromiseFunction;
    }

    /**
     * Converts Single result to Value.
     * @param result - The result
     * @param <T> - Object type.
     * @return - Encoded javascript promise.
     */
    public <T> Value toPromiseJson(Single<T> result) {
        Single<String> encodedResult = result.flatMap(r -> Json.encode(r).toSingle());
        JsPromiseJson executor = new JsPromiseJson(encodedResult);
        return createPromiseFunction.create(executor);
    }
}
