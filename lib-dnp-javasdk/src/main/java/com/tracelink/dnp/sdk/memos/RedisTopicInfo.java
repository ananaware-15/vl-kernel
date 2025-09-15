package com.tracelink.dnp.sdk.memos;

import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;

import java.io.Closeable;

abstract class RedisTopicInfo {

    private final TLMessageListener<?> listener;

    protected RedisTopicInfo(TLMessageListener<?> listener) {
        this.listener = listener;
    }

    Completable close() {
        return Try.run(listener::close).toCompletable();
    }
}
