package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.polyglot.PolyglotInterop;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

import java.nio.ByteBuffer;

public class JsInteropDelegate implements PolyglotInterop {

    private PolyglotInterop delegate;

    public void initialize(PolyglotInterop interop) {
        this.delegate = interop;
    }

    @Override
    public <T> Value toAsyncAny(Single<T> result) {
        return delegate.toAsyncAny(result);
    }

    @Override
    public Value toAsyncArrayBuffer(Single<ByteBuffer> result) {
        return delegate.toAsyncArrayBuffer(result);
    }

    @Override
    public Value toAsyncBoolean(Single<Boolean> result) {
        return delegate.toAsyncBoolean(result);
    }

    @Override
    public <T> Value toAsyncElasticsearchSearchResult(Single<T> result) {
        return delegate.toAsyncElasticsearchSearchResult(result);
    }

    @Override
    public Value toAsyncNumber(Single<? extends Number> result) {
        return delegate.toAsyncNumber(result);
    }

    @Override
    public <T> Value toAsyncObject(Single<T> result) {
        return delegate.toAsyncObject(result);
    }

    @Override
    public Value toAsyncObjectFromJson(Single<String> result) {
        return delegate.toAsyncObjectFromJson(result);
    }

    @Override
    public Value toAsyncString(Single<String> result) {
        return delegate.toAsyncString(result);
    }

    @Override
    public Value toAsyncEmpty(Completable result) {
        return delegate.toAsyncEmpty(result);
    }

    @Override
    public <T> Value toGuestObject(T data) {
        return delegate.toGuestObject(data);
    }

    @Override
    public Value toGuestObjectFromJson(String data) {
        return delegate.toGuestObjectFromJson(data);
    }

    @Override
    public Value toGuestObjectFromByteBuffer(ByteBuffer byteBuffer) {
        return delegate.toGuestObjectFromByteBuffer(byteBuffer);
    }
}
