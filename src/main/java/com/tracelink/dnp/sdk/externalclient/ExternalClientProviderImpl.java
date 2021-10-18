package com.tracelink.dnp.sdk.externalclient;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.externalclient.ExternalClient;
import com.tracelink.dnp.adminutils.externalclient.ExternalClientProvider;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.utils.functional.Try;

import java.util.concurrent.ConcurrentMap;

public class ExternalClientProviderImpl implements ExternalClientProvider {

    private static final ConcurrentMap<String, ExternalClient> CLIENT_MAP = Maps.newConcurrentMap();

    @Override
    public Try<ExternalClient> getClient(DnpContextRx dnpContextRx) {
        return Try.ofNullable(dnpContextRx)
                .map(DnpContextRxImpl.class::cast)
                .map(context -> {
                    var moduleName = context.getModuleContext().getModuleName();
                    return CLIENT_MAP.computeIfAbsent(moduleName, ign -> new ExternalClientImpl(dnpContextRx));
                });
    }
}
