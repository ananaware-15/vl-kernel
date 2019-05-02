package com.tracelink.tde.sdk.database.worldview;

import com.tracelink.wv.client.impl.WorldviewClientHazelcast;
import com.tracelink.wv.client.impl.WorldviewDatabaseHazelcast;
import io.vertx.reactivex.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class WorldviewContextDatabase implements com.tracelink.tde.api.context.Database {
    private Logger logger = LoggerFactory.getLogger(WorldviewDatabase.class);

    private Vertx vertx;

    private WorldviewDatabase worldviewDatabase;

    /**
     * Constructor for DefaultDatabase
     *
     * @param vertx pass the vertx context
     */
    public WorldviewContextDatabase(Vertx vertx) {
        this.vertx = vertx;
    }

    @Override
    public WorldviewContextDatabase withDB(String dbName) {
        if (worldviewDatabase == null) {
            logger.info("Worldview initialization. DB name is {}.", dbName);
            WorldviewClientHazelcast worldviewClientHazelcast = new WorldviewClientHazelcast(vertx);
            WorldviewDatabaseHazelcast worldviewDatabaseHazelcast = worldviewClientHazelcast
                    .getDb(dbName)
                    .orElse(worldviewClientHazelcast
                            .createDb(dbName)
                            .getOrElseGet(throwable -> null));

            worldviewDatabase = new WorldviewDatabase();
            System.out.println("======zwang: worldviewClientHazelcast is null ? " + worldviewClientHazelcast.toString());
            System.out.println("======zwang: " + worldviewDatabaseHazelcast.toString());
            worldviewDatabase.setInternalDatabase(worldviewDatabaseHazelcast);
        }
        return this;
    }

    @Override
    public WorldviewDatabase wv() {
        return worldviewDatabase;
    }
}
