package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wvcache.rx.datacache.DataLoader;
import com.tracelink.wvcache.rx.querycache.QueryLoader;
import com.tracelink.wvcache.rx.querycache.QueryCacheRequest;
import com.tracelink.wvcache.rx.querycache.QueryCacheResult;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;

public class MemcachedClientRxImpl extends BaseMemcachedClient implements MemcachedClientRx {

    private MemcachedClientRxImpl(ContextLogger logger,
                                  MemcachedClientDelegate delegate,
                                  DnpHeaderData dnpHeaderData,
                                  SchemaValidator schemaValidator,
                                  WvAccessControls wvAccessControls) {
        super(logger, delegate, dnpHeaderData, schemaValidator, wvAccessControls, null);
    }


    public static MemcachedClientRxImpl getMemcacheClientRx(ContextLogger logger,
                                                            MemcachedClientDelegate delegate,
                                                            DnpHeaderData dnpHeaderData,
                                                            SchemaValidator schemaValidator,
                                                            WvAccessControls wvAccessControls) {
        return new MemcachedClientRxImpl(logger, delegate, dnpHeaderData, schemaValidator, wvAccessControls);
    }

    public Single<Map<String,String>> getWithLoader(Set<String> keys, DataLoader loader, ContextLogger logger) {
        return memcachedClientDelegate.getWithLoad(keys, loader, logger)
                .flatMap(resultSet -> {
                    var acResult = validateAccessControls(resultSet);
                    Optional<Map.Entry<String, Try<Boolean>>> failure = acResult.entrySet().stream()
                            .filter(e -> e.getValue().isFailure()).findFirst();
                    if (failure.isEmpty()) {
                        return Single.just(resultSet);
                    }
                    return Single.error(failure.get().getValue().getCause());
                });
    }


    public Single<QueryCacheResult> getQueryWithLoader(QueryCacheRequest queryCacheRequest,
                                                       QueryLoader loader,
                                                       ContextLogger logger) {
        return memcachedClientDelegate.getQueryWithLoad(queryCacheRequest, loader, logger);
    }

    @Override
    public Single<String> get(String key) {
        return memcachedClientDelegate.get(key, contextLogger);
    }
    
    @Override
    public Single<Map<String, String>> get(Set<String> keys) {
        return memcachedClientDelegate.get(keys, contextLogger);
    }

    @Override
    public Single<Boolean> set(String key, String val) {
        return memcachedClientDelegate.set(key, val, contextLogger);
    }

    @Override
    public Completable delete(String key) {
        return memcachedClientDelegate.delete(key, contextLogger);
    }

    @Override
    public Completable delete(Set<String> keys) {
        return memcachedClientDelegate.delete(keys, contextLogger);
    }
}
