package com.tracelink.dnp.sdk.database.worldview;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.database.Database;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

@Deprecated
public class WorldviewClientsCache implements TLCache {

    private static final ContextLogger LOG = DnpLoggerFactory.builder().createLogger(WorldviewClientsCache.class);

    /**
     * The pair has dbName as left part, appName as right part.
     */
    private static Cache<DbConfig, WorldviewDatabaseImpl> wvClients;
    private static volatile boolean initialed = false;
    private static WorldviewClientsCache INSTANCE;
    private Vertx vertx;

    private WorldviewClientsCache() {}

    private static class WorldviewClientsCacheHolder {
        public static final WorldviewClientsCache INSTANCE = new WorldviewClientsCache();
    }

    public static WorldviewClientsCache getInstance() {
        return WorldviewClientsCacheHolder.INSTANCE;
    }

    /**
     * Initial a loading cache for wv clients
     * @param vertx         - vertx
     */
    public synchronized void init(Vertx vertx) {
        if (!initialed) {
            this.vertx = vertx;
            wvClients = CacheBuilder.newBuilder()
                    .maximumSize(100)
                    .expireAfterWrite(30, TimeUnit.DAYS)
                    .build();
            initialed = true;
        }
    }

    /**
     * Get the WvClient for specific dbName and appName
     * @param vertx the vertx instance
     * @param dbConfig contains information such as dbName, dsName, and appName
     * @return Try of the client
     */
    public Maybe<Database> getClient(Vertx vertx, DbConfig dbConfig) {
        return Single.just(dbConfig)
                .flatMapMaybe(cfg -> Maybe.fromCallable(() -> wvClients.getIfPresent(cfg)))
                .switchIfEmpty(Single.defer(() -> WorldviewDatabaseImpl.builder()
                        .withVertx(vertx)
                        .withDbName(dbConfig.getDbName())
                        .withAppName(dbConfig.getAppName())
                        .withDataspace(dbConfig.getDataspace())
                        .withLogger(LOG)
                        .build()
                        .initDbInstance(LOG))
                        .doOnSuccess(db -> wvClients.put(dbConfig, db)))
                .map(db -> (Database) db)
                .toMaybe();
    }

    /**
     * Remove all WvClients with appName being the given String appName
     * @param appName         - appName
     * @return Try of void
     */
    public Try<Void> removeWvClientsForApp(String appName) {
        return Try.run(() -> {
            Set<DbConfig> keys = wvClients.asMap().keySet();
            for (DbConfig key : keys) {
                if (key != null && key.getAppName() != null && key.getAppName().equals(appName)) {
                    var client = wvClients.getIfPresent(key);
                    if (client != null) {
                        SchemasRepo.getInstance(vertx, LOG).removeListener(client);
                        wvClients.invalidate(key);
                    }
                }
            }
        });
    }

    /**
     * Remove all WvClients with given dataspace name
     * @param dataspace         - dataspace name
     * @return Try of void
     */
    public Try<Void> removeWvClientsWithDataspace(String dataspace) {
        return Try.run(() -> {
            Set<DbConfig> keys = wvClients.asMap().keySet();
            for (DbConfig key : keys) {
                if (key != null && key.getDataspace() != null && key.getDataspace().equals(dataspace)) {
                    var client = wvClients.getIfPresent(key);
                    if (client != null) {
                        SchemasRepo.getInstance(vertx, LOG).removeListener(client);
                        wvClients.invalidate(key);
                    }
                }
            }
        });
    }

    /**
     * Check if the cache contains specific WvClients
     * @param dbConfig contains information such as dbName, dsName, and appName
     * @return Try of TRUE if contains; else Try of FALSE
     */
    public Try<Boolean> containsWvClient(DbConfig dbConfig) {
        return Try.ofNullable(wvClients.getIfPresent(dbConfig) == null ? Boolean.FALSE : Boolean.TRUE);
    }
}
