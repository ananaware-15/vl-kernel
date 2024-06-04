package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchJsonMapper;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotInterop;
import com.tracelink.dnp.sdk.polyglot.PolyglotInteropBuilder;
import com.tracelink.dnp.sdk.utils.CachedSupplier;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

import java.nio.ByteBuffer;

public class JavaScriptInterop implements PolyglotInterop {

    private final PolyglotContext context;
    private final ContextLogger logger;
    private final CachedSupplier<Value> jsonParser;
    private final CachedSupplier<Value> arrayConstruct;

    /**
     * Construct JavaScriptInterop.
     *
     * @param builder - Builder
     */
    public JavaScriptInterop(PolyglotInteropBuilder builder) {
        this.context = builder.getContext();
        this.logger = builder.getLogger();
        this.jsonParser = new CachedSupplier<>(() -> context.getBindings().getMember("JSON").getMember("parse"));
        this.arrayConstruct = new CachedSupplier<>(() -> context.getBindings().getMember("ArrayBuffer"));
    }

    /**
     * Converts {@code Single<T>} result to Value.
     *
     * @param result - Rx API result
     * @param <T>    - Object type
     * @return Encoded javascript promise
     */
    @Override
    public <T> Value toAsyncAny(Single<T> result) {
        AnyPromise<T> promise = new AnyPromise<>(context, logger, result);
        return promise.toPromise();
    }

    /**
     * Converts {@code Single<ByteBuffer>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded asynchronous result
     */
    @Override
    public Value toAsyncArrayBuffer(Single<ByteBuffer> result) {
        ArrayBufferPromise promise = new ArrayBufferPromise(context, logger, result);
        return promise.toPromise();
    }

    /**
     * Converts {@code Single<Boolean>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded asynchronous result
     */
    @Override
    public Value toAsyncBoolean(Single<Boolean> result) {
        BooleanPromise promise = new BooleanPromise(context, logger, result);
        return promise.toPromise();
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
        Single<String> encodedResult = result.flatMap(r -> ElasticsearchJsonMapper.encode(r).toSingle());
        JsonPromise promise = new JsonPromise(context, logger, encodedResult);
        return promise.toPromise();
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
        ObjectPromise<T> promise = new ObjectPromise<>(context, logger, result);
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
        JsonPromise promise = new JsonPromise(context, logger, result);
        return promise.toPromise();
    }

    /**
     * Converts {@code Single<String>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded asynchronous result
     */
    @Override
    public Value toAsyncString(Single<String> result) {
        StringPromise promise = new StringPromise(context, logger, result);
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
        EmptyPromise promise = new EmptyPromise(context, logger, result);
        return promise.toPromise();
    }

    /**
     * Converts a host object to an object in the guest language format.
     *
     * @param data - Object to convert
     * @param <T>  - Object type
     * @return Guest object
     */
    @Override
    public <T> Value toGuestObject(T data) {
        if (data instanceof String) {
            return toGuestObjectFromJson((String) data);
        } else {
            return toGuestObjectFromAny(data);
        }
    }

    /**
     * Converts a String in JSON format to an object in the guest language format.
     *
     * @param data - JSON string to convert
     * @return Guest object
     */
    @Override
    public Value toGuestObjectFromJson(String data) {
        return Try.of(() -> jsonParser.get().execute(data))
                .getOrElseGet(ex -> Value.asValue(data));
    }

    /**
     * Converts a ByteBuffer to an object in the guest language.
     *
     * @param byteBuffer - Byte buffer to convert
     * @return Guest object
     */
    @Override
    public Value toGuestObjectFromByteBuffer(ByteBuffer byteBuffer) {
        return arrayConstruct.get().newInstance(byteBuffer);
    }

    private Value toGuestObjectFromAny(Object data) {
        return Json.encode(data)
                .mapTry(json -> jsonParser.get().execute(json))
                .getOrElseGet(ex -> Value.asValue(data));
    }
}
