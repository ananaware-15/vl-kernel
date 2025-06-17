package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.wv.utils.common.model.tcp.DbConfig;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static java.util.Optional.ofNullable;

public class TLDBDelegatorsCache implements TLCache {

    private static final ContextLogger LOG = DnpLoggerFactory.builder().createLogger(TLDBDelegatorsCache.class);
    private static final TLDBDelegatorsCache INSTANCE = new TLDBDelegatorsCache();

    /**
     * The pair has dbName as left part, appName as right part.
     */
    private Cache<DbConfig, Maybe<TLDBDelegator>> tldbClients;
    private static volatile boolean initialized = false;
    private Vertx vertx;


    private TLDBDelegatorsCache() {}

    public static TLDBDelegatorsCache getInstance() {
        return INSTANCE;
    }

    /**
     * Initial a loading cache for TLDBclients
     * @param vertx         - vertx
     */
    public synchronized void init(Vertx vertx) {
        if (!initialized) {
            this.vertx = vertx;
            tldbClients = CacheBuilder.newBuilder()
                    .maximumSize(100)
                    .expireAfterWrite(30, TimeUnit.DAYS)
                    .build();
            initialized = true;
        }
    }

    /**
     * Get the WvClient for specific dbName and appName
     * @param vertx         - Vertx instance
     * @param moduleContext - Module context
     * @param dbConfig      - Contains information such as dbName, dsName, and appName
     * @return Try of the client
     */
    public Maybe<TLDBDelegator> getClient(Vertx vertx, ModuleContext moduleContext, DbConfig dbConfig) {

        return ofNullable(tldbClients.getIfPresent(dbConfig))
                .orElse(Maybe.empty())
                .switchIfEmpty(Maybe.defer(() -> {
                    var delegator = TLDBDelegator.builder()
                            .withVertx(vertx)
                            .withDbName(dbConfig.getDbName())
                            .withAppName(dbConfig.getAppName())
                            .withDataspace(dbConfig.getDataspace())
                            .withContextLogger(LOG)
                            .withModuleContext(moduleContext)
                            .build()
                            .initDbInstance(LOG)
                            .toMaybe()
                            .cache();
                    tldbClients.put(dbConfig, delegator);
                    return delegator;
                }));
    }
    
    /**
     * Remove all TLDBClients with appName being the given String appName.
     *
     * @param appName - appName
     * @return Completable
     */
    public Completable removeClientsForApp(String appName) {
        var entries = tldbClients.asMap().entrySet().stream()
                .filter(entry -> ObjectUtils.allNotNull(entry.getKey(), entry.getValue()))
                .filter(entry -> StringUtils.equals(entry.getKey().getAppName(), appName))
                .collect(Collectors.toList());

        return Observable.fromIterable(entries)
                .flatMapCompletable(entry -> entry.getValue().flatMapCompletable(delegate -> {
                    SchemasRepo.getInstance(vertx, LOG).removeListener(delegate);
                    tldbClients.invalidate(entry.getKey());
                    return Completable.complete();
                }));
    }

    /**
     * Remove all TLDBClients with given dataspace name.
     *
     * @param dataspace - dataspace name
     * @return Completable
     */
    public Completable removeClientsWithDataspace(String dataspace) {
        var entries = tldbClients.asMap().entrySet().stream()
                .filter(entry -> ObjectUtils.allNotNull(entry.getKey(), entry.getValue()))
                .filter(entry -> StringUtils.equals(entry.getKey().getDataspace(), dataspace))
                .collect(Collectors.toList());

        return Observable.fromIterable(entries)
                .flatMapCompletable(entry -> entry.getValue().flatMapCompletable(delegate -> {
                    SchemasRepo.getInstance(vertx, LOG).removeListener(delegate);
                    tldbClients.invalidate(entry.getKey());
                    return Completable.complete();
                }));
    }
}
