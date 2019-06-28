package com.tracelink.tde.sdk.database.worldview;

import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.tde.api.database.Database;
import com.tracelink.tde.sdk.cache.TLCache;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.TimeUnit;

public class WorldviewClientsCache implements TLCache {

    protected final Logger logger = LoggerFactory.getLogger(WorldviewClientsCache.class);
    private static LoadingCache<String, Database> wvClients;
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
     *
     */
    public void init(Vertx vertx) {
        if (!initialed) {
            wvClients = getLoadingCache(100,
                    10,
                    TimeUnit.MINUTES,
                    dbName -> new WorldviewDatabaseImpl(vertx)
                            .withDB(dbName));
        }
    }

    public Try<Database> getWvClient(String dbName) {
        return Try.of(() -> wvClients.get(dbName));
    }
}
