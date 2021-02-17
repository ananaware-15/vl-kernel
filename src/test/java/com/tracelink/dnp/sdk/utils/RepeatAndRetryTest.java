package com.tracelink.dnp.sdk.utils;

import io.reactivex.Observable;
import org.apache.commons.compress.utils.Lists;
import org.junit.Test;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;

public class RepeatAndRetryTest {

    /**
     * The purpose of this test is to illustrate how to use a RepeatAndRetry object for repeatWhen and retryWhen
     * operation of an Observable.
     */
    @Test
    public void tesRepeatAndRetry() {
        List<AtomicInteger> testList = Lists.newArrayList();
        RepeatAndRetry repeatAndRetry = RepeatAndRetry.builder()
                .withCondition(retryCount -> testList.size() < 3)
                .withDelayStrategy(retryCount -> Observable.timer(10, TimeUnit.MILLISECONDS))
                .build();

        AtomicInteger root = new AtomicInteger(-1);
        AtomicInteger totalIterations = new AtomicInteger();
        //This test will invoke (resubscribe to) getRootObservable until the testList.size() has 3 elements.
        //Note that for each iteration the totalIterations is incremented and an element will be added to the testList.
        //However in the case when the root becomes 0 the map will throw an exception so no element
        // will be added to the testList. Because of that the totalIterations count at the end of test execution
        // has to be 4 (3 increments for successful division and 1 for division to 0)
        var getRootObservable = Observable.fromCallable(() -> root);
        Observable.defer(() -> getRootObservable)
                .map(item -> {
                    totalIterations.incrementAndGet();
                    int r = 2 / item.incrementAndGet();
                    item.set(r);
                    return item;
                })
                .map(testList::add)
                .repeatWhen(repeatAndRetry::getRepeat)
                .retryWhen(repeatAndRetry::getRetry)
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(1, TimeUnit.SECONDS)
                .assertComplete();
        assertEquals(4, totalIterations.get());
        assertEquals(3, testList.size());
    }
}