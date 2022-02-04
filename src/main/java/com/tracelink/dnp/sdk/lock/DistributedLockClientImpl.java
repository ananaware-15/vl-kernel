package com.tracelink.dnp.sdk.lock;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.lock.DistributedLockClient;
import com.tracelink.dnp.adminutils.lock.TLLock;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.impl.Arguments;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.shareddata.SharedData;


import java.util.Objects;
import java.util.concurrent.TimeUnit;


public class DistributedLockClientImpl implements DistributedLockClient {
    private static final int MIN_WAIT_TIME = 1;
    private static final int MAX_WAIT_TIME = 1000;
    private static final String WAIT_TIME_VALIDATION_MSG = "Wait Time should be greater than 0 and less than "
            + "1000 milliseconds";
    private static final String LOCK_NAME_VALIDATION_MSG = "Lock name cannot be null";
    private final SharedData sharedData;
    private final Vertx vertx;

    /**
     * Initialization of DistributedLockClient
     */
    public DistributedLockClientImpl() {
        this.vertx = VertxUtils.getInstance().getVertx().orElseThrow();
        this.sharedData = vertx.sharedData();
    }

    /**
     * Acquiring asynchronous lock by specifying a timeout
     *
     * @param name           name of the lock.
     * @param waitTime       attempts to acquire a lock for the given name within timeout.
     * @param waitTimeUnit   unit of wait time
     * @return return lock if successfully acquired else exception
     */
    @Override
    public Try<TLLock> acquireLockTry(String name, int waitTime, TimeUnit waitTimeUnit) {
        Objects.requireNonNull(name, LOCK_NAME_VALIDATION_MSG);
        if (waitTimeUnit != TimeUnit.MILLISECONDS) {
            waitTime = (int) TimeUnit.MILLISECONDS.convert(waitTime, waitTimeUnit);
        }
        Arguments.requireInRange(waitTime, MIN_WAIT_TIME, MAX_WAIT_TIME, WAIT_TIME_VALIDATION_MSG);
        return ScheduledRxUtils.tryFromSingle(acquireLock(name, waitTime));
    }

    /**
     * Acquiring asynchronous lock by specifying a timeout
     *
     * @param name         name of the lock.
     * @param waitTime     attempts to acquire a lock for the given name within timeout.
     * @param waitTimeUnit unit of wait time
     * @return return lock if successfully acquired else exception
     */
    @Override
    public Single<TLLock> acquireLockSingle(String name, int waitTime, TimeUnit waitTimeUnit) {
        Objects.requireNonNull(name, LOCK_NAME_VALIDATION_MSG);
        if (waitTimeUnit != TimeUnit.MILLISECONDS) {
            waitTime = (int) TimeUnit.MILLISECONDS.convert(waitTime, waitTimeUnit);
        }
        Arguments.requireInRange(waitTime, MIN_WAIT_TIME, MAX_WAIT_TIME, WAIT_TIME_VALIDATION_MSG);
        return acquireLock(name, waitTime);

    }

    /**
     * Acquiring asynchronous lock by specifying a timeout
     * @param name           name of the lock.
     * @param waitTime       attempts to acquire a lock for the given name within timeout in Milliseconds.
     * @return return lock if successfully acquired else exception
     */
    public Single<TLLock> acquireLock(String name, int waitTime) {
        return sharedData.rxGetLockWithTimeout(name, waitTime)
                .map(TLLockImpl::new);
    }
}
