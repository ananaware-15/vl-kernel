package com.tracelink.dnp.sdk.context.synchronize;

import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import io.reactivex.Completable;
import io.reactivex.Single;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class LockTestClient implements LockClientRx {

    private final String name;
    private final boolean doAcquire;

    public LockTestClient(String name) {
        this.name = name;
        if (name.contains(":")) {
            String[] parts = name.split(":");
            this.doAcquire = Boolean.parseBoolean(parts[1]);
        } else {
            this.doAcquire = true;
        }
    }

    @Override
    public Single<LockClientRx> tryAcquire(long waitTime, long leaseTime, TimeUnit timeUnits) {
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
}
