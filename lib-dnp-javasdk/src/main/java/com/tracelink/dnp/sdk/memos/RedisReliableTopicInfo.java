package com.tracelink.dnp.sdk.memos;

import io.reactivex.Completable;
import org.redisson.api.RReliableTopicRx;

import static hu.akarnokd.rxjava3.bridge.RxJavaBridge.toV2Completable;

public class RedisReliableTopicInfo extends RedisTopicInfo {
    private final RReliableTopicRx reliableTopicRx;
    private final String listenerId;

    RedisReliableTopicInfo(TLMessageListener<?> listener, RReliableTopicRx reliableTopicRx, String listenerId) {
        super(listener);
        this.reliableTopicRx = reliableTopicRx;
        this.listenerId = listenerId;
    }

    @Override
    Completable close() {
        return toV2Completable(reliableTopicRx.removeListener(listenerId))
                .andThen(Completable.defer(super::close));
    }
}
