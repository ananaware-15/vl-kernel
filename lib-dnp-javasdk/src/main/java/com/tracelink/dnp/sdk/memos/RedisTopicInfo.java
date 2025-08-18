package com.tracelink.dnp.sdk.memos;

import io.reactivex.Completable;

abstract class RedisTopicInfo {

    abstract Completable close();
}
