package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.utils.functional.Try;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class CountDownLatchHelper {

    private static final long DEFAULT_TIMEOUT = 10;
    private static final TimeUnit DEFAULT_TIMEOUT_UNIT = TimeUnit.SECONDS;
    private final int initialCount;
    private CountDownLatch countDownLatch;

    public CountDownLatchHelper(int count) {
        this.initialCount = count;
        this.countDownLatch = new CountDownLatch(count);
    }

    public void countDown() {
        countDownLatch.countDown();
    }

    public boolean await() {
        return await(DEFAULT_TIMEOUT, DEFAULT_TIMEOUT_UNIT);
    }

    public boolean await(long timeout, TimeUnit unit) {
        return Try.of(() -> countDownLatch.await(timeout, unit)).orElse(false);
    }

    public void reset() {
        reset(initialCount);
    }

    public void reset(int count) {
        countDownLatch = new CountDownLatch(count);
    }
}
