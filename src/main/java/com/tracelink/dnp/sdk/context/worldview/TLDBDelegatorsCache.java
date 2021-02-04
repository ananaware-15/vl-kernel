package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.exceptions.TooManyRetriesException;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.RetryWithDelay;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.reactivex.Flowable;
import io.reactivex.Maybe;
import io.reactivex.functions.BiFunction;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Optional.ofNullable;

public class TLDBDelegatorsCache implements TLCache {

    private static final ContextLogger LOG = DnpLoggerFactory.builder().createLogger(TLDBDelegatorsCache.class);
    private static final int MAX_NUM_RETRIES = 30;

    /**
     * The pair has dbName as left part, appName as right part.
     */
    private Cache<DbConfig, Maybe<TLDBDelegator>> tldbClients;
    private static volatile boolean initialized = false;
    private static TLDBDelegatorsCache INSTANCE;
    private Vertx vertx;


    private TLDBDelegatorsCache() {}

    private static class TLDBClientsRxCacheContainer {
        public static final TLDBDelegatorsCache INSTANCE = new TLDBDelegatorsCache();
    }

    public static TLDBDelegatorsCache getInstance() {
        return TLDBClientsRxCacheContainer.INSTANCE;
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
     * @param vertx     the vertx instance
     * @param dbConfig contains information such as dbName, dsName, and appName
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

//                                AtomicInteger counter = new AtomicInteger();
//                                return errors
//                                        .takeWhile(e -> counter.getAndIncrement() != 30)
//                                        .flatMap(e -> {
//                                            LOG.error("Failed to init TLDB", e);
//                                            return Flowable.timer(5, TimeUnit.SECONDS);
//                                        });
//                            })
                            .toMaybe()
                            .cache();
                    tldbClients.put(dbConfig, delegator);
                    return delegator;
                }));
    }
    
    /**
     * Remove all TLDBClients with appName being the given String appName
     * @param appName         - appName
     * @return Try of void
     */
    public Try<Void> removeClientsForApp(String appName) {
        return Try.run(() -> {
            Set<DbConfig> keys = tldbClients.asMap().keySet();
            for (DbConfig key : keys) {
                if (key != null && key.getAppName() != null && key.getAppName().equals(appName)) {
                    var client = tldbClients.getIfPresent(key);
                    if (client != null) {
                        client.doOnSuccess(del -> {
                            SchemasRepo.getInstance(vertx, LOG).removeListener(del);
                            tldbClients.invalidate(key);
                        }).subscribe();

                    }
                }
            }
        });
    }

    /**
     * Remove all TLDBClients with given dataspace name
     * @param dataspace         - dataspace name
     * @return Try of void
     */
    public Try<Void> removeClientsWithDataspace(String dataspace) {
        return Try.run(() -> {
            Set<DbConfig> keys = tldbClients.asMap().keySet();
            for (DbConfig key : keys) {
                if (key != null && key.getDataspace() != null && key.getDataspace().equals(dataspace)) {
                    var client = tldbClients.getIfPresent(key);
                    if (client != null) {
                        client.doOnSuccess(del -> {
                            SchemasRepo.getInstance(vertx, LOG).removeListener(del);
                            tldbClients.invalidate(key);
                        }).subscribe();
                    }
                }
            }
        });
    }

    /**
     * Check if the cache contains specific TLDBClients
     * @param dbConfig contains information such as dbName, dsName, and appName
     * @return Try of TRUE if contains; else Try of FALSE
     */
    public Try<Boolean> containsClient(DbConfig dbConfig) {
        return Try.ofNullable(tldbClients.getIfPresent(dbConfig) == null ? Boolean.FALSE : Boolean.TRUE);
    }

    private Pair<Throwable, Integer> onRetry(Throwable ex, int retryCount) {
        if (retryCount >= MAX_NUM_RETRIES) {
            throw new RuntimeException("Too many retries, max: " + MAX_NUM_RETRIES, ex);
        }
        return Pair.of(ex, retryCount);
    }
}
