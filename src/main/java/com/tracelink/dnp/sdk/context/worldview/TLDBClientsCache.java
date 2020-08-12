package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.reactivex.Maybe;
import io.vertx.reactivex.core.Vertx;

import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public class TLDBClientsCache implements TLCache {

    private static final ContextLogger LOG = DnpLoggerFactory.builder().createLogger(TLDBClientsCache.class);

    /**
     * The pair has dbName as left part, appName as right part.
     */
    private static LoadingCache<DbConfig, TLDBClientImpl> tldbClients;
    private static volatile boolean initialized = false;
    private static TLDBClientsCache INSTANCE;
    private Vertx vertx;


    private TLDBClientsCache() {}

    private static class TLDBClientsCacheContainer {
        public static final TLDBClientsCache INSTANCE = new TLDBClientsCache();
    }

    public static TLDBClientsCache getInstance() {
        return TLDBClientsCacheContainer.INSTANCE;
    }

    /**
     * Initialize a loading cache for TLDB clients
     * @param vertx         - vertx
     */
    public synchronized void init(Vertx vertx) {
        if (!initialized) {
            this.vertx = vertx;
            tldbClients = getLoadingCache(100,
                    30,
                    TimeUnit.DAYS,
                    dbConfig -> TLDBClientImpl.builder()
                            .withVertx(vertx)
                            .withDbName(dbConfig.getDbName())
                            .withAppName(dbConfig.getAppName())
                            .withDataspace(dbConfig.getDataspace())
                            .withContextLogger(LOG)
                            .build()
                            .initDbInstance(LOG)
            );
            initialized = true;
        }
    }

    /**
     * Get the TLDBClient for specific dbName and appName
     * @param vertx     the vertx instance
     * @param dbConfig contains information such as dbName, dsName, and appName
     * @return Try of the client
     */
    public Maybe<TLDBClient> getClient(Vertx vertx, DbConfig dbConfig) {
        return vertx.rxExecuteBlocking(promise -> Try.of(() -> tldbClients.get(dbConfig))
                .onSuccess((Consumer<TLDBClient>) promise::complete)
                .onFailure(promise::fail)
        );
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
                    var client = tldbClients.get(key);
                    SchemasRepo.getInstance(vertx, LOG).removeListener(client);
                    tldbClients.invalidate(key);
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
                    var client = tldbClients.get(key);
                    SchemasRepo.getInstance(vertx, LOG).removeListener(client);
                    tldbClients.invalidate(key);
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
}
