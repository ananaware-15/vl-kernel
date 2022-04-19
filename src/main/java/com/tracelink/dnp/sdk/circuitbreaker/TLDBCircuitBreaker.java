package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.exceptions.TLDBServerBusyException;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;

public class TLDBCircuitBreaker extends CircuitBreakerInvocationHandler {

    /**
     * Create a new proxy instance for a TLDBClientRx.
     *
     * @param tldbClientRx - Target client
     * @return TLDBClientRx proxy
     */
    public static TLDBClientRx newProxyInstance(TLDBClientRxImpl tldbClientRx, Map<String, Object> config) {
        return (TLDBClientRx) Proxy.newProxyInstance(
                TLDBCircuitBreaker.class.getClassLoader(),
                new Class[] { TLDBClientRx.class },
                new TLDBCircuitBreaker(tldbClientRx, config));
    }

    private TLDBCircuitBreaker(TLDBClientRxImpl target, Map<String, Object> config) {
        super(target, config);
    }

    @Override
    protected List<Class<? extends Throwable>> getCustomExceptions() {
        return Lists.newArrayList(TLDBServerBusyException.class);
    }
}
