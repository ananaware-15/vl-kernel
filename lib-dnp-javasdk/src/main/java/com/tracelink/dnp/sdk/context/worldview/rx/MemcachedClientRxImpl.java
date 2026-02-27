package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.ExplicitCacheMetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.common.ImplicitCacheMetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.security.RequestAccessControl;
import com.tracelink.wvcache.rx.datacache.DataLoader;
import com.tracelink.wvcache.rx.querycache.QueryCacheRequest;
import com.tracelink.wvcache.rx.querycache.QueryCacheResult;
import com.tracelink.wvcache.rx.querycache.QueryLoader;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;

import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class MemcachedClientRxImpl extends BaseMemcachedClient implements MemcachedClientRx {


    private MemcachedClientRxImpl(ContextLogger logger,
                                  MemcachedClientDelegate delegate,
                                  DnpHeaderData dnpHeaderData,
                                  ClientSchemaManager clientSchemaManager,
                                  WvAccessControls wvAccessControls,
                                  WorldviewMetricRegistry metricRegistry,
                                  SolutionClient solutionClient) {
        super(logger, delegate, dnpHeaderData, clientSchemaManager, wvAccessControls, metricRegistry, solutionClient);
    }

    /**
     * get an instance of MemcachedClientRxImpl for reading/writing to the Worldview Memcached cluster.
     *
     * @param logger the opus logger
     * @param moduleContext module context
     * @param delegate the wvcache delegate
     * @param dnpHeaderData request header data
     * @param clientSchemaManager client schema manager to use
     * @param wvAccessControls access control utils
     * @param solutionClient the solution client
     * @return the Memcached client object
     */
    public static MemcachedClientRxImpl getMemcacheClientRx(ContextLogger logger,
                                                            ModuleContext moduleContext,
                                                            MemcachedClientDelegate delegate,
                                                            DnpHeaderData dnpHeaderData,
                                                            ClientSchemaManager clientSchemaManager,
                                                            WvAccessControls wvAccessControls,
                                                            SolutionClient solutionClient) {
        WorldviewMetricRegistry metricRegistry =
                new WorldviewMetricRegistry(MemcachedClientRxImpl.class, moduleContext);
        return new MemcachedClientRxImpl(logger,
                delegate,
                dnpHeaderData,
                clientSchemaManager,
                wvAccessControls,
                metricRegistry,
                solutionClient);
    }

    /**
     * gets a value from the cache. If the value is found in the cache, and it is not stale,
     * that value will be returned. If the value is not found in the cache, the supplied loader will be
     * invoked to fetch the value. The value is then added to the cache and returned to the caller.
     *
     * @param keys the set of keys to fetch from the cache
     * @param loader the loader impl to use when a value is not found in the cache
     * @param logger the logger
     * @param requestAccessControlBuilder requestAccessControlBuilder
     * @return a Map of key to values that were found.
     */
    public Single<Map<String,String>> getWithLoader(Set<String> keys, DataLoader loader, ContextLogger logger,
                                                    RequestAccessControl.Builder requestAccessControlBuilder) {
        return wrapInMetricsSingle(
                memcachedClientDelegate.getWithLoad(keys, loader, logger)
                        .flatMap(result -> wrapInMetricsSingle(applyAccessControl(result, requestAccessControlBuilder,
                                        false),
                                ImplicitCacheMetricsEnum.GET_WITH_LOADER_ACCESS_CONTROL_CHECK)),
                ImplicitCacheMetricsEnum.GET_WITH_LOADER_INVOKE
        );
    }

    private boolean hasAccess(String primaryKey, Map<String, Try<Boolean>> acResult) {
        return acResult.containsKey(primaryKey)
                && acResult.get(primaryKey).isSuccess()
                && acResult.get(primaryKey).get();
    }

    private Single<Map<String, String>> applyAccessControl(Map<String, String> resultSet,
                                                           RequestAccessControl.Builder requestAccessControlBuilder,
                                                           Boolean isWrite) {
        var acResult = validateAccessControls(resultSet, requestAccessControlBuilder, isWrite);
        acResult.entrySet().stream().forEach(entry -> contextLogger.debug("cache:applyAccessControl acResult key :{}, "
                + "value :{}", entry.getKey(), entry.getValue()));
        var resultAfterAc = resultSet.entrySet().stream().filter(es -> {
            if (!hasAccess(es.getKey(), acResult)) {
                contextLogger.debug(() -> "doc filtered due to access control: " + es.getKey());
                return false;
            }
            return true;
        }).collect(Collectors.toMap(
                Map.Entry::getKey,
                Map.Entry::getValue
        ));
        return Single.just(resultAfterAc);
    }

    /**
     * Given a QueryCacheRequest and a QueryLoader, this method first attempts to find the query result
     * in the Implicit Cache. If the result is found and is not stale, the result is returned. If the result
     * is not found or is stale, the QueryLoader is used to read the data from TLDB, add it to the cache and return
     * it to the caller.
     *
     * @param queryCacheRequest the query for which to return the result
     * @param loader the loader to use if the data is not found in the cache
     * @param logger the Opus logger
     * @return the query result wrapped in a QueryCacheResult
     */
    public Single<QueryCacheResult> getQueryWithLoader(QueryCacheRequest queryCacheRequest,
                                                       QueryLoader loader,
                                                       ContextLogger logger) {
        return wrapInMetricsSingle(memcachedClientDelegate.getQueryWithLoad(queryCacheRequest, loader, logger),
                ImplicitCacheMetricsEnum.QUERY_WITH_LOADER_INVOKE
        );
    }

    /**
     * obtains a cache lock on the supplied key and then deletes the entry from the cache.
     *
     * @param key the key to lock and delete
     * @return a Completable of the result
     */
    public Completable lockAndDelete(String key) {
        return wrapInMetricsCompletable(memcachedClientDelegate.lockAndDelete(key, contextLogger),
                ImplicitCacheMetricsEnum.LOCKING_DELETE_INVOKE
        );
    }

    /**
     * obtains a cache lock on the supplied keys and then deletes the entries from the cache.
     *
     * @param keys the set of keys to lock and delete
     * @return a Completable of the result
     */
    public Completable lockAndDelete(Set<String> keys) {
        return wrapInMetricsCompletable(memcachedClientDelegate.lockAndDelete(keys, contextLogger),
                ImplicitCacheMetricsEnum.LOCKING_DELETE_INVOKE
        );
    }

    public Completable lock(String key, int expiryTime) {
        return memcachedClientDelegate.lock(key, contextLogger, expiryTime);
    }

    @Override
    public Maybe<String> get(String key) {
        Maybe<String> action = memcachedClientDelegate.get(key, contextLogger);
        return wrapInMetricsMaybeWithSize(action, ExplicitCacheMetricsEnum.EXPLICIT_GET);
    }

    @Override
    public Single<Map<String, String>> get(Set<String> keys) {
        Single<Map<String, String>> action = memcachedClientDelegate.get(keys, contextLogger);
        return wrapInMetricsSingleWithSize(action, ExplicitCacheMetricsEnum.EXPLICIT_GET_MANY);
    }

    @Override
    public Single<Boolean> set(String key, int expirationInSeconds, String val) {
        var bytes = val.getBytes().length;
        Single<Boolean> action = setInternal(key, expirationInSeconds, val, bytes);
        return wrapInMetricsSingleWithSizeAndExpiration(action, ExplicitCacheMetricsEnum.EXPLICIT_SET,
                expirationInSeconds, bytes);
    }

    private Single<Boolean> setInternal(String key, int expirationInSeconds, String val, int bytes) {
        if (expirationInSeconds > 1814400 || expirationInSeconds <= 0) {
            return Single.error(new BadRequestException("Explicit cache validation failed,"
                    + " expiration seconds outside limit (1-1814400)"));
        } else if (bytes > 5242880) {
            //1048576 = 1MegaByte
            return Single.error(new BadRequestException("Explicit cache validation failed, Data size more than 5MB"));
        }
        return memcachedClientDelegate.set(key, val, expirationInSeconds, contextLogger);
    }

    @Override
    public Completable delete(String key) {
        var action = memcachedClientDelegate.delete(key, contextLogger);
        return wrapInMetricsCompletable(action, ExplicitCacheMetricsEnum.EXPLICIT_DELETE);
    }

    @Override
    public Completable delete(Set<String> keys) {
        var action = memcachedClientDelegate.delete(keys, contextLogger);
        return wrapInMetricsCompletable(action, ExplicitCacheMetricsEnum.EXPLICIT_DELETE_MANY);
    }
}
