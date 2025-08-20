package com.tracelink.dnp.sdk.memos;

import io.reactivex.Completable;
import org.redisson.api.RPatternTopicRx;

public class RedisPatternTopicInfo extends RedisTopicInfo {
    private final RPatternTopicRx patternTopicRx;
    private final int listenerId;

    RedisPatternTopicInfo(RPatternTopicRx patternTopicRx, int listenerId) {
        this.patternTopicRx = patternTopicRx;
        this.listenerId = listenerId;
    }

    @Override
    Completable close() {
        return Completable.fromAction(() -> patternTopicRx.removeListener(listenerId));
    }
}
