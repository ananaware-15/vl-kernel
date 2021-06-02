package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchJsonMapper;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

import java.nio.ByteBuffer;
import java.util.List;

/**
 * class for transforming java objects to Javascript objects.
 */
public class JsJava {
    private Value createPromiseFunction;
    private Value toArrayBufferFunction;
    private GraalContext context;
    private ModuleContext moduleContext;
    private ContextLogger logger;

    /**
     * Initialize the JsJava.
     *
     * @param context       - GraalVM context
     * @param moduleContext - Context of the module
     * @param logger        - Logger
     */
    public void init(GraalContext context, ModuleContext moduleContext, ContextLogger logger) {
        this.createPromiseFunction = context.getBindings(JsUtils.LANG).getMember("_tlAwaitExecutor");
        this.toArrayBufferFunction = context.getBindings(JsUtils.LANG).getMember("_byteBufferToArrayBuffer");
        this.context = context;
        this.moduleContext = moduleContext;
        this.logger = logger;
    }

    public ModuleContext getModuleContext() {
        return this.moduleContext;
    }

    private void verifyContextInitialization() {
        if (this.context == null) {
            throw new IllegalStateException("The context has not been initialized yet");
        }
    }

    /**
     * Executes the {@code JsPromise}.
     *
     * @param jsPromise - the promise to be executed.
     * @return Encoded javascript promise
     */
    public Value createPromise(JsPromise jsPromise) {
        verifyContextInitialization();
        return createPromiseFunction.execute(jsPromise);
    }

    /**
     * Converts {@code Single<ByteBuffer>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded javascript promise
     */
    public Value toPromiseArrayBuffer(Single<ByteBuffer> result) {
        Single<Value> encodedResult = result.map(this::toArrayBuffer);
        JsPromiseValue executor = new JsPromiseValue(encodedResult, context, logger);
        return this.createPromise(executor);
    }

    /**
     * Converts {@code Single<List<T>>} result to Value.
     *
     * @param result - Rx API result
     * @param <T>    - Object type
     * @return Encoded javascript promise
     */
    public <T> Value toPromiseList(Single<List<T>> result) {
        Single<Value> encodedResult = result.map(Value::asValue);
        JsPromiseValue executor = new JsPromiseValue(encodedResult, context, logger);
        return this.createPromise(executor);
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
        JsPromiseJson executor = new JsPromiseJson(encodedResult, context, logger);
        return this.createPromise(executor);
    }

    /**
     * Converts {@code Single<T>} result to Value. A different mapper {@link ElasticsearchJsonMapper} is needed for
     * Elasticsearch Search Result, since we need to configure ObjectMapper to skip getKeyAsNumber method
     * when serializing
     *
     * @param result - Rx API result
     * @param <T>    - Object type
     * @return Encoded javascript promise
     */
    public <T> Value toPromiseElasticsearchSearchResultJson(Single<T> result) {
        Single<String> encodedResult = result.flatMap(r -> ElasticsearchJsonMapper.encode(r).toSingle());
        JsPromiseJson executor = new JsPromiseJson(encodedResult, context, logger);
        return this.createPromise(executor);
    }

    /**
     * Converts {@code Single<String>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded javascript promise
     */
    public Value toPromiseJsonFromString(Single<String> result) {
        JsPromise executor = new JsPromiseJson(result, context, logger);
        return this.createPromise((executor));
    }

    /**
     * Converts {@code Single<String>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded javascript promise
     */
    public Value toPromiseString(Single<String> result) {
        JsPromiseString executor = new JsPromiseString(result, context, logger);
        return this.createPromise(executor);
    }

    /**
     * Converts {@code Single<Boolean>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded javascript promise
     */
    public Value toPromiseBoolean(Single<Boolean> result) {
        JsPromiseBoolean executor = new JsPromiseBoolean(result, context, logger);
        return this.createPromise(executor);
    }

    /**
     * Converts {@code ByteBuffer} byteBuffer to ArrayBuffer.
     *
     * @param byteBuffer - the ByteBuffer.
     * @return an ArrayBuffer.
     */
    public Value toArrayBuffer(ByteBuffer byteBuffer) {
        verifyContextInitialization();
        return this.toArrayBufferFunction.execute(byteBuffer);
    }

    /**
     * Converts {@code Completable} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded javascript promise
     */
    public Value toCompletable(Completable result) {
        JsPromise executor = new JsCompletable(result, context, logger);
        return this.createPromise((executor));
    }
}
