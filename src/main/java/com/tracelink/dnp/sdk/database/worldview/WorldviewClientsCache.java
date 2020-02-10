package com.tracelink.dnp.sdk.database.worldview;

import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.api.database.Database;
import com.tracelink.dnp.sdk.cache.TLCache;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Set;
import java.util.concurrent.TimeUnit;

public class WorldviewClientsCache implements TLCache {

    /**
     * The pair has dbName as left part, appName as right part.
     */
    private static LoadingCache<Pair<String, String>, Database> wvClients;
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
                    10,
                    TimeUnit.MINUTES,
                    pair -> new WorldviewDatabaseImpl(vertx)
                            .withDB(pair.getLeft())
                            .withAppName(pair.getRight())
            );
            initialed = true;
        }
    }

    /**
     * Get the WvClient for specific dbName and appName
     * @param pair         - left is DB name, right is app name
     * @return Try of the client
     */
    public Try<Database> getWvClient(Pair<String, String> pair) {
        return Try.of(() -> wvClients.get(pair));
    }

    /**
     * Remove all WvClients with appName being the given String appName
     * @param appName         - appName
     * @return Try of void
     */
    public Try<Void> removeWvClientsForApp(String appName) {
        return Try.run(() -> {
            Set<Pair<String, String>> keys = wvClients.asMap().keySet();
            for (Pair<String, String> key : keys) {
                if (key.getRight().equals(appName)) {
                    wvClients.invalidate(key);
                }
            }
        });
    }

    /**
     * Check if the cache contains specific WvClients
     * @param pair         - left is DB name, right is app name
     * @return Try of TRUE if contains; else Try of FALSE
     */
    public Try<Boolean> containsWvClient(Pair<String, String> pair) {
        return Try.ofNullable(wvClients.getIfPresent(pair) == null ? Boolean.FALSE : Boolean.TRUE);
    }
}
