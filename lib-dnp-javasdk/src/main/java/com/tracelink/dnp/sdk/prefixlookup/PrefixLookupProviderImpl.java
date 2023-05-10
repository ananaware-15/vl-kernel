package com.tracelink.dnp.sdk.prefixlookup;

import com.google.auto.service.AutoService;
import com.google.common.collect.Maps;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupProvider;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;
import java.util.concurrent.ConcurrentMap;

@AutoService(PrefixLookupProvider.class)
public class PrefixLookupProviderImpl implements PrefixLookupProvider {

    private static final ConcurrentMap<Vertx, Single<PrefixLookupManager>> MANAGERS = Maps.newConcurrentMap();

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
        return MANAGERS.computeIfAbsent(vertx,
                vx -> PrefixLookupManagerVertex.build(vx, logger, configMap).initializeRedisClient().cache());
    }
}
