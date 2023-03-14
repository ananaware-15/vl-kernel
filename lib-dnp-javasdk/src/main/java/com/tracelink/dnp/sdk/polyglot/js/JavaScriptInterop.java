package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchJsonMapper;
import com.tracelink.dnp.sdk.polyglot.PolyglotInterop;
import com.tracelink.dnp.sdk.polyglot.PolyglotInteropBuilder;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

import java.nio.ByteBuffer;

public class JavaScriptInterop implements PolyglotInterop {

    private final Value promiseBinding;
    private final Value jsonBinding;
    private final ContextLogger logger;

    /**
     * Construct JavaScriptInterop.
     *
     * @param builder - Builder
     */
    public JavaScriptInterop(PolyglotInteropBuilder builder) {
        Value bindings = builder.getBindings();
        this.promiseBinding = bindings.getMember("Promise");
        this.jsonBinding = bindings.getMember("JSON");
        this.logger = builder.getLogger();
    }

    /**
     * Converts {@code Single<ByteBuffer>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded asynchronous result
     */
    @Override
    public Value toAsyncArrayBuffer(Single<ByteBuffer> result) {
        return null;
    }

    /**
     * Converts {@code Single<Boolean>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded asynchronous result
     */
    @Override
    public Value toAsyncBoolean(Single<Boolean> result) {
        return null;
    }

    /**
     * Converts {@code Single<T>} result to Value. A different mapper {@link ElasticsearchJsonMapper} is needed for
     * Elasticsearch Search Result, since we need to configure ObjectMapper to skip getKeyAsNumber method
     * when serializing
     *
     * @param result - Rx API result
     * @param <T>    - Object type
     * @return Encoded asynchronous result
     */
    @Override
    public <T> Value toAsyncElasticsearchSearchResult(Single<T> result) {
        return null;
    }

    /**
     * Converts {@code Single<T>} result to Value.
     *
     * @param result - Rx API result
     * @param <T>    - Object type
     * @return Encoded asynchronous result
     */
    @Override
    public <T> Value toAsyncObject(Single<T> result) {
        Single<String> encodedResult = result.flatMap(r -> Json.encode(r).toSingle());
        JsonPromise promise = new JsonPromise(promiseBinding, logger, encodedResult, this);
        return promise.toPromise();
    }

    /**
     * Converts {@code Single<String>} (JSON string) result to Value.
     *
     * @param result - Rx API result
     * @return Encoded asynchronous result
     */
    @Override
    public Value toAsyncObjectFromJson(Single<String> result) {
        return null;
    }

    /**
     * Converts {@code Single<String>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded asynchronous result
     */
    @Override
    public Value toAsyncString(Single<String> result) {
        StringPromise promise = new StringPromise(promiseBinding, logger, result);
        return promise.toPromise();
    }

    /**
     * Converts {@code Completable} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded asynchronous result
     */
    @Override
    public Value toAsyncEmpty(Completable result) {
        return null;
    }

    /**
     * Converts a host object to an object in the guest language format.
     *
     * @param data - Object to convert
     * @param <T>  - Object type
     * @return Guest object
     */
    public <T> Value toGuestObject(T data) {
        return toGuestObjectFromJson(Json.encode(data).orElseThrow(RuntimeException::new));
    }

    /**
     * Converts a String in JSON format to an object in the guest language format.
     *
     * @param data - JSON string to convert
     * @return Guest object
     */
    public Value toGuestObjectFromJson(String data) {
        return jsonBinding.getMember("parse").execute(data);
    }
}
