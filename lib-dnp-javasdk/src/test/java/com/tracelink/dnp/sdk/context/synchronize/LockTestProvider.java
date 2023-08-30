package com.tracelink.dnp.sdk.context.synchronize;

import com.google.auto.service.AutoService;
import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import com.tracelink.redisclient.lock.LockProvider;

@AutoService(LockProvider.class)
public class LockTestProvider implements LockProvider {

    @Override
    public LockClientRx getClient(String name) {
        return new LockTestClient(name);
    }
}
