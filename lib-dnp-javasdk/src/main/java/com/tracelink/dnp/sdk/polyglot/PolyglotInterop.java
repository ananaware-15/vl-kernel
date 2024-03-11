package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.sdk.context.worldview.ElasticsearchJsonMapper;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

import java.nio.ByteBuffer;

public interface PolyglotInterop {

    /**
     * Converts {@code Single<T>} result to Value.
     *
     * @param result - Rx API result
     * @param <T>    - Object type
     * @return Encoded asynchronous result
     */
    <T> Value toAsyncAny(Single<T> result);

    /**
     * Converts {@code Single<ByteBuffer>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded asynchronous result
     */
    Value toAsyncArrayBuffer(Single<ByteBuffer> result);

    /**
     * Converts {@code Single<Boolean>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded asynchronous result
     */
    Value toAsyncBoolean(Single<Boolean> result);

    /**
     * Converts {@code Single<T>} result to Value. A different mapper {@link ElasticsearchJsonMapper} is needed for
     * Elasticsearch Search Result, since we need to configure ObjectMapper to skip getKeyAsNumber method
     * when serializing
     *
     * @param result - Rx API result
     * @param <T>    - Object type
     * @return Encoded asynchronous result
     */
    <T> Value toAsyncElasticsearchSearchResult(Single<T> result);

    /**
     * Converts {@code Single<T>} result to Value.
     *
     * @param result - Rx API result
     * @param <T>    - Object type
     * @return Encoded asynchronous result
     */
    <T> Value toAsyncObject(Single<T> result);

    /**
     * Converts {@code Single<String>} (JSON string) result to Value.
     *
     * @param result - Rx API result
     * @return Encoded asynchronous result
     */
    Value toAsyncObjectFromJson(Single<String> result);

    /**
     * Converts {@code Single<String>} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded asynchronous result
     */
    Value toAsyncString(Single<String> result);

    /**
     * Converts {@code Completable} result to Value.
     *
     * @param result - Rx API result
     * @return Encoded asynchronous result
     */
    Value toAsyncEmpty(Completable result);

    /**
     * Converts a host object to an object in the guest language format.
     *
     * @param data - Object to convert
     * @param <T>  - Object type
     * @return Guest object
     */
    <T> Value toGuestObject(T data);

    /**
     * Converts a String in JSON format to an object in the guest language format.
     *
     * @param data - JSON string to convert
     * @return Guest object
     */
    Value toGuestObjectFromJson(String data);

    /**
     * Converts a ByteBuffer to an object in the guest language.
     *
     * @param byteBuffer - Byte buffer to convert
     * @return Guest object
     */
    Value toGuestObjectFromByteBuffer(ByteBuffer byteBuffer);

    /**
     * Create a new PolyglotInterop builder.
     *
     * @return PolyglotInterop builder
     */
    static PolyglotInteropBuilder builder() {
        return new PolyglotInteropBuilder();
    }
}
