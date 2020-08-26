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
     * Initializes JsPromisify.
     *
     * @param createPromiseFunction - The create promise function.
     */
    public JsPromisify(DnpContextJs.CreatePromiseFunction createPromiseFunction) {
        this.createPromiseFunction = createPromiseFunction;
    }

    /**
     * Converts {@code Single<T>} result to Value.
     *
     * @param result - Rx API result
     * @param <T>    - Object type
     * @return Encoded javascript promise
     */
    public <T> Value toPromiseJson(Single<T> result) {
        Single<String> encodedResult = result.flatMap(r -> Json.encode(r).toSingle());
        JsPromiseJson executor = new JsPromiseJson(encodedResult);
        return createPromiseFunction.create(executor);
    }

    /**
     * Converts {@code Single<String>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded javascript promise
     */
    public Value toPromiseString(Single<String> result) {
        JsPromiseString executor = new JsPromiseString(result);
        return createPromiseFunction.create(executor);
    }

    /**
     * Converts {@code Single<Boolean>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded javascript promise
     */
    public Value toPromiseBoolean(Single<Boolean> result) {
        JsPromiseBoolean executor = new JsPromiseBoolean(result);
        return createPromiseFunction.create(executor);
    }
}
