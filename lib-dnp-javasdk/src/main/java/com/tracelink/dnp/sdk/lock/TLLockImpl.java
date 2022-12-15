package com.tracelink.dnp.sdk.lock;

import com.tracelink.dnp.adminutils.lock.TLLock;
import io.vertx.reactivex.core.shareddata.Lock;


public class TLLockImpl implements TLLock {

    private final Lock lock;

    public TLLockImpl(Lock lock) {
        this.lock = lock;
    }

    /**
     * Release the lock. Once the lock is released another thread will be able to obtain the lock.
     */
    @Override
    public void release() {
        lock.release();
    }

}

