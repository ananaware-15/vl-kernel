package com.tracelink.dnp.sdk.mpf;

import com.google.auto.service.AutoService;
import com.tracelink.dnp.adminutils.mpf.ExternalMessageClient;
import com.tracelink.dnp.adminutils.mpf.MessageClientProvider;
import io.reactivex.Single;

@AutoService(MessageClientProvider.class)
public class MessageClientProviderImpl implements MessageClientProvider {

    private static ExternalMessageClient externalMessageClient = null;
    private static final Object LOCK = new Object();

    @Override
    public Single<ExternalMessageClient> getClient() {
        if (externalMessageClient == null) {
            synchronized (LOCK) {
                if (externalMessageClient == null) {
                    return Single.just(new ExternalMessageClientImpl())
                            .flatMap(ExternalMessageClientImpl::initialize)
                            .doOnSuccess(client -> externalMessageClient = client);
                }
            }
        }

        return Single.just(externalMessageClient);
    }
}
