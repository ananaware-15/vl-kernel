package com.tracelink.dnp.sdk.prefixlookup;

import com.google.auto.service.AutoService;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupProvider;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;

@AutoService(PrefixLookupProvider.class)
public class PrefixLookupProviderImpl implements PrefixLookupProvider {

    /**
     * Get a Prefix Lookup Manager.
     *
     * @param vertx     - Vertx instance
     * @param logger    - Context logger
     * @param configMap - Module config
     * @return PrefixLookupManager
     */
    @Override
    public Single<PrefixLookupManager> getManager(Vertx vertx, ContextLogger logger, Map<String, Object> configMap) {
        return PrefixLookupManagerVertex.build(vertx, logger, configMap).initializeRedisClient();
    }
}
