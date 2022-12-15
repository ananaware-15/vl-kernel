/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;

/**
 * Class to capture metric of a method that returns Completable, Single, or a Maybe
 */
public class MetricUtils {

    public static Completable wrapMetricInCompletable(Completable handler, Timer timer) {
        return Single.just(Timer.start())
                .flatMapCompletable(sample -> handler.doOnEvent(th -> sample.stop(timer)));
    }

    public static <T> Single<T> wrapMetricInSingle(Single<T> handler, Timer timer) {
        return Single.just(Timer.start())
                .flatMap(sample -> handler.doOnEvent((res, ex) -> sample.stop(timer)));
    }

    public static <T> Maybe<T> wrapMetricInMaybe(Maybe<T> handler, Timer timer) {
        return Single.just(Timer.start())
                .flatMapMaybe(sample -> handler.doOnEvent((res, ex) -> sample.stop(timer)));
    }
}
