package com.tracelink.dnp.sdk.mpf;

import com.google.auto.service.AutoService;
import com.tracelink.dnp.adminutils.mpf.ExternalMessageClient;
import com.tracelink.dnp.adminutils.mpf.MessageClientProvider;
import io.reactivex.Single;

@AutoService(MessageClientProvider.class)
public class MessageClientProviderImpl implements MessageClientProvider {

    @Override
    public Single<ExternalMessageClient> getClient() {
        return Single.just(new ExternalMessageClientImpl())
                .flatMap(ExternalMessageClientImpl::initialize);
    }
}
