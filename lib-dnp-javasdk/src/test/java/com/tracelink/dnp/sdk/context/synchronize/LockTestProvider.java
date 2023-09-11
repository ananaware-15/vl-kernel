package com.tracelink.dnp.sdk.context.synchronize;

import com.google.auto.service.AutoService;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import com.tracelink.redisclient.lock.LockProvider;

import java.util.concurrent.ConcurrentMap;

@AutoService(LockProvider.class)
public class LockTestProvider implements LockProvider {

    private static final ConcurrentMap<String, LockClientRx> LOCKS = Maps.newConcurrentMap();

    @Override
    public LockClientRx getClient(String name) {
        return LOCKS.computeIfAbsent(name, LockTestClient::new);
    }
}
