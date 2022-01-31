package com.tracelink.dnp.sdk.lock;

import com.tracelink.dnp.adminutils.lock.TLLock;
import io.vertx.core.shareddata.Lock;
import org.apache.ignite.IgniteSemaphore;

import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;

public class TLLockImpl implements Lock {
    private final IgniteSemaphore semaphore;
    private final Executor lockReleaseExec;
    private final AtomicBoolean released = new AtomicBoolean();

    public TLLockImpl(IgniteSemaphore semaphore, Executor lockReleaseExec) {
        this.semaphore = semaphore;
        this.lockReleaseExec = lockReleaseExec;
    }

    /**
     * Release the lock. Once the lock is released another thread will be able to obtain the lock.
     */
    @Override
    public void release() {
        if (released.compareAndSet(false, true)) {
            lockReleaseExec.execute(semaphore::release);
        }

    }
}
