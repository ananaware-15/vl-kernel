package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.adminutils.circuitbreaker.TLProxyProvider;

public class TLProxyProviderImpl implements TLProxyProvider {

    @Override
    public <T> T newProxyInstance(T target, Class<T> targetInterface) {
        return CircuitBreakerProxy.newProxyInstance(target, targetInterface);
    }
}
