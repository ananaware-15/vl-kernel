package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchJsonMapper;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotInterop;
import com.tracelink.dnp.sdk.polyglot.PolyglotInteropBuilder;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

import java.nio.ByteBuffer;

/**
 * class for transforming java objects to Javascript objects.
 */
public class JsJava implements PolyglotInterop {
    private final Value createPromiseFunction;
    private final GraalContext context;
    private final ContextLogger logger;
    private final JsWrapper jsWrapper = new JsWrapper();

    /**
     * Construct JsJava.
     *
     * @param builder - Interop builder
     */
    public JsJava(PolyglotInteropBuilder builder) {
        this((GraalContext) builder.getContext(), builder.getLogger());
    }

    /**
     * Construct the JsJava.
     *
     * @param context - GraalVM context
     * @param logger  - Logger
     */
    JsJava(GraalContext context, ContextLogger logger) {
        this.createPromiseFunction = context.getBindings(JsUtils.LANG).getMember("_tlAwaitExecutor");
        this.context = context;
        this.logger = logger;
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
    private Value createPromise(JsPromise jsPromise) {
        verifyContextInitialization();
        return createPromiseFunction.execute(jsPromise);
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
        JsPromiseAny<T> executor = new JsPromiseAny<>(result, context, logger);
        return this.createPromise(executor);
    }

    /**
     * Converts {@code Single<ByteBuffer>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded javascript promise
     */
    @Override
    public Value toAsyncArrayBuffer(Single<ByteBuffer> result) {
        JsPromiseByteBuffer executor = new JsPromiseByteBuffer(result, context, logger);
        return this.createPromise(executor);
    }

    /**
     * Converts {@code Single<T>} result to Value.
     *
     * @param result - Rx API result
     * @param <T>    - Object type
     * @return Encoded javascript promise
     */
    @Override
    public <T> Value toAsyncObject(Single<T> result) {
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
    @Override
    public <T> Value toAsyncElasticsearchSearchResult(Single<T> result) {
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
    @Override
    public Value toAsyncObjectFromJson(Single<String> result) {
        JsPromise executor = new JsPromiseJson(result, context, logger);
        return this.createPromise((executor));
    }

    /**
     * Converts {@code Single<String>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded javascript promise
     */
    @Override
    public Value toAsyncString(Single<String> result) {
        JsPromiseString executor = new JsPromiseString(result, context, logger);
        return this.createPromise(executor);
    }

    /**
     * Converts {@code Single<Boolean>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded javascript promise
     */
    @Override
    public Value toAsyncBoolean(Single<Boolean> result) {
        JsPromiseBoolean executor = new JsPromiseBoolean(result, context, logger);
        return this.createPromise(executor);
    }

    /**
     * Converts {@code Completable} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded javascript promise
     */
    @Override
    public Value toAsyncEmpty(Completable result) {
        JsPromise executor = new JsCompletable(result, context, logger);
        return this.createPromise((executor));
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
        return jsWrapper.wrapForJavaScript(data);
    }

    /**
     * Converts a String in JSON format to an object in the guest language format.
     *
     * @param data - JSON string to convert
     * @return Guest object
     */
    @Override
    public Value toGuestObjectFromJson(String data) {
        return jsWrapper.wrapJsonForJavaScript(data);
    }

    /**
     * Converts a ByteBuffer to an object in the guest language.
     *
     * @param byteBuffer - Byte buffer to convert
     * @return Guest object
     */
    @Override
    public Value toGuestObjectFromByteBuffer(ByteBuffer byteBuffer) {
        return context.getBindings(JsUtils.LANG).getMember("ArrayBuffer").newInstance(byteBuffer);
    }
}
