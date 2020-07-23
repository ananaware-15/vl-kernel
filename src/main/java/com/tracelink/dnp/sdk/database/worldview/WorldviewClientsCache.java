package com.tracelink.dnp.sdk.database.worldview;

import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.database.Database;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.vertx.reactivex.core.Vertx;

import java.util.Set;
import java.util.concurrent.TimeUnit;

@Deprecated
public class WorldviewClientsCache implements TLCache {

    private static final ContextLogger LOG = DnpLoggerFactory.builder().createLogger(WorldviewClientsCache.class);

    /**
     * The pair has dbName as left part, appName as right part.
     */
    private static LoadingCache<DbConfig, Database> wvClients;
    private static volatile boolean initialed = false;
    private static WorldviewClientsCache INSTANCE;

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
            wvClients = getLoadingCache(100,
                    30,
                    TimeUnit.DAYS,
                    dbConfig -> WorldviewDatabaseImpl.builder()
                            .withVertx(vertx)
                            .withDbName(dbConfig.getDbName())
                            .withAppName(dbConfig.getAppName())
                            .withDataspace(dbConfig.getDataspace())
                            .build()
                            .initDbInstance(LOG)
            );
            initialed = true;
        }
    }

    /**
     * Get the WvClient for specific dbName and appName
     * @param dbConfig contains information such as dbName, dsName, and appName
     * @return Try of the client
     */
    public Try<Database> getWvClient(DbConfig dbConfig) {
        return Try.of(() -> wvClients.get(dbConfig));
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
                    wvClients.invalidate(key);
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
                    wvClients.invalidate(key);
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
