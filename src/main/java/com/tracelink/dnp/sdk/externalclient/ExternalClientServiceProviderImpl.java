package com.tracelink.dnp.sdk.externalclient;

import com.tracelink.dnp.adminutils.externalclient.ExternalClientService;
import com.tracelink.dnp.adminutils.externalclient.ExternalClientServiceProvider;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import io.reactivex.Single;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class ExternalClientServiceProviderImpl implements ExternalClientServiceProvider {

    private static final ConcurrentMap<String, ExternalClientService> CLIENT_SERVICE_MAP = new ConcurrentHashMap<>();

    @Override
    public Single<ExternalClientService> getClient(DnpContextRx dnpContextRx) {
        return Single.just(dnpContextRx)
                .onErrorResumeNext(ex -> Single.error(new IllegalArgumentException("DnpContextRx instance missing or not provided")))
                .map(dcrx -> (DnpContextRxImpl) dcrx)
                .map(dcrxImpl -> {
                    var appName = dcrxImpl.getModuleContext().getAppName();
                    return CLIENT_SERVICE_MAP.putIfAbsent(appName, new ExternalClientServiceImpl(dnpContextRx));
                })
                ;
    }

}
