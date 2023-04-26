package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.adminutils.circuitbreaker.TLCircuitBreakerProxyProvider;

public class TLCircuitBreakerProxyProviderImpl implements TLCircuitBreakerProxyProvider {

    @Override
    public <T> T newProxyInstance(T target, Class<T> targetInterface) {
        String name = targetInterface.getSimpleName().replace("Client", "").toLowerCase();
        return CircuitBreakerProxy.newProxyInstance(target, targetInterface, name);
    }
}
