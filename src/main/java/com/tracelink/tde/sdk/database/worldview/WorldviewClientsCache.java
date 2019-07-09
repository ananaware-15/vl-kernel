package com.tracelink.tde.sdk.database.worldview;

import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.tde.api.database.Database;
import com.tracelink.tde.api.database.context.WriteContext;
import com.tracelink.tde.sdk.cache.TLCache;
import com.tracelink.tde.sdk.context.SchemasRepo;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

public class WorldviewClientsCache implements TLCache {

    protected final Logger logger = LoggerFactory.getLogger(WorldviewClientsCache.class);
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
     *
     */
    public void init(Vertx vertx) {
        if (!initialed) {
            wvClients = getLoadingCache(100,
                    10,
                    TimeUnit.MINUTES,
                    pair -> {
                // Remove log
                        logger.info("Pair pass into clients cache init(): {}, {}", pair.getLeft() ,pair.getRight());
                        logger.info("Left: {}", pair.getLeft());
                        logger.info("Right: {}" ,pair.getRight());
                        WorldviewDatabaseImpl worldviewDatabase = new WorldviewDatabaseImpl(vertx)
                                .withDB(pair.getLeft());
                        worldviewDatabase.insertSchema(
                                toList(SchemasRepo.getInstance().getSchemasForApp(pair.getRight())),
                                new WriteContext.Builder().build()).subscribe();
                        logger.info("Schemas from schemaRepo:");
                        for (String s : SchemasRepo.getInstance().getSchemasForApp(pair.getRight())) {
                            logger.info("schema: {}", s);
                        }
                        logger.info("Finish scanning schemas from map");
                        return worldviewDatabase;
                    }
            );
        }
    }

    public Try<Database> getWvClient(Pair<String, String> pair) {
        return Try.of(() -> wvClients.get(pair));
    }

    private List<String> toList(Set<String> set) {
        List<String> list = new ArrayList<>();
        for (String s : set) {
            list.add(s);
        }
        return list;
    }
}
