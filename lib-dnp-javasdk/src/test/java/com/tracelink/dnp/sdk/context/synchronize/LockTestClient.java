package com.tracelink.dnp.sdk.context.synchronize;

import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import io.reactivex.Completable;
import io.reactivex.Single;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class LockTestClient implements LockClientRx {

    private final String name;
    private boolean doAcquire = true;

    public LockTestClient(String name) {
        this.name = name;
    }

    @Override
    public Single<LockClientRx> tryAcquire(int waitTime, TimeUnit waitTimeUnit) {
        return doAcquire
                ? Single.just(this)
                : Single.error(new TimeoutException("Timeout waiting for lock " + name));
    }

    @Override
    public Completable release() {
        return Completable.complete();
    }

    public String getName() {
        return name;
    }

    public void setDoAcquire(boolean doAcquire) {
        this.doAcquire = doAcquire;
    }
}
