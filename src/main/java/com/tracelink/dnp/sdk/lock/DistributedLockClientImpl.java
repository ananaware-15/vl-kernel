package com.tracelink.dnp.sdk.lock;

import com.tracelink.dnp.adminutils.lock.DistributedLockClient;
import com.tracelink.dnp.adminutils.lock.TLLock;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.Promise;
import io.vertx.core.impl.Arguments;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.shareddata.Lock;
import io.vertx.core.spi.cluster.ClusterManager;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import io.vertx.core.shareddata.impl.SharedDataImpl;

public class DistributedLockClientImpl implements DistributedLockClient {

    private final ClusterManager clusterManager;
    private final SharedDataImpl sharedData;
    private final VertxInternal vertx;

    /**
     * Initialization of DistributedLockClient
     *
     * @param clusterManager   cluster manager instance
     * @param sharedData       shared data instance
     * @param vertx            vertx instance
     */
    public DistributedLockClientImpl(ClusterManager clusterManager, SharedDataImpl sharedData, VertxInternal vertx) {
        this.clusterManager = clusterManager;
        this.sharedData = sharedData;
        this.vertx = vertx;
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
        int newWaitTime = 0;
        Objects.requireNonNull(name, "name");
        Arguments.requireInRange(waitTime, 1, 1000, "Wait Time should be greater than 0 "
                + "and less than 1000 milliseconds");
        if (waitTimeUnit != TimeUnit.MILLISECONDS) {
            newWaitTime = (int) TimeUnit.MILLISECONDS.convert(waitTime , waitTimeUnit);
            if (clusterManager == null) {
                return (Try<TLLock>) sharedData.getLocalLockWithTimeout(name, newWaitTime);
            } else {
                Promise<Lock> promise = vertx.promise();
                clusterManager.getLockWithTimeout(name, newWaitTime, promise);
                return (Try<TLLock>) promise.future();



            }
        } else {
            if (clusterManager == null) {
                return (Try<TLLock>) sharedData.getLocalLockWithTimeout(name, waitTime);
            } else {
                Promise<Lock> promise = vertx.promise();
                clusterManager.getLockWithTimeout(name, waitTime, promise);
                return (Try<TLLock>) promise.future();
            }
        }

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
    public Single<TLLock> acquireLockSingle(String name, int waitTime, TimeUnit waitTimeUnit) {
        int newWaitTime = 0;
        Objects.requireNonNull(name, "name");
        Arguments.requireInRange(waitTime, 1, 1000, "Wait Time should be greater than 0 "
                + "and less than 1000 milliseconds");
        if (waitTimeUnit != TimeUnit.MILLISECONDS) {
            newWaitTime = (int) TimeUnit.MILLISECONDS.convert(waitTime , waitTimeUnit);
            if (clusterManager == null) {
                return (Single<TLLock>) sharedData.getLocalLockWithTimeout(name, newWaitTime);
            } else {
                Promise<Lock> promise = vertx.promise();
                clusterManager.getLockWithTimeout(name, newWaitTime, promise);
                return (Single<TLLock>) promise.future();
            }
        } else {
            if (clusterManager == null) {
                return (Single<TLLock>) sharedData.getLocalLockWithTimeout(name, waitTime);
            } else {
                Promise<Lock> promise = vertx.promise();
                clusterManager.getLockWithTimeout(name, waitTime, promise);
                return (Single<TLLock>) promise.future();
            }
        }
    }
}
