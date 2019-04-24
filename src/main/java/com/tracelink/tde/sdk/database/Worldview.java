/*
 * Copyright (c) 2019 TraceLink, Inc All Rights Reserved
 * User: nyang
 * Date: 2019-04-18
 */

package com.tracelink.tde.sdk.database;

import com.tracelink.tde.api.context.Database;
import com.tracelink.tde.api.functional.Try;
import com.tracelink.wv.client.api.WorldviewClient;
import com.tracelink.wv.client.api.WorldviewDatabase;
import com.tracelink.wv.client.impl.WorldviewClientHazelcast;
import io.vertx.reactivex.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Worldview implements Database {

    private Logger logger = LoggerFactory.getLogger(Worldview.class);

    private Vertx vertx;

    private WorldviewDatabase worldviewDatabase;

    /**
     * Constructor for Worldview
     * @param vertx pass the vertx context
     */

    public Worldview(Vertx vertx) {
        this.vertx = vertx;
    }

    @Override
    public Worldview withDB(String dbName) {
        if (worldviewDatabase == null) {
            logger.info("Worldview initialization. DB name is {}.", dbName);
            WorldviewClient worldviewClient = new WorldviewClientHazelcast(vertx);
            worldviewDatabase = worldviewClient
                    .getDb(dbName)
                    .orElse(worldviewClient
                            .createDb(dbName)
                            .getOrElseGet(throwable -> null));
        }
        return this;
    }

    @Override
    public WorldviewDatabase wv() {
        return worldviewDatabase;
    }
}
