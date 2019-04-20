/*
 * Copyright (c) 2019 TraceLink, Inc All Rights Reserved
 * User: nyang
 * Date: 2019-04-18
 */

package com.tracelink.tde.sdk.database;

import com.tracelink.tde.api.context.Database;
import com.tracelink.wv.client.api.WorldviewClient;
import com.tracelink.wv.client.impl.WorldviewClientHazelcast;
import io.vertx.reactivex.core.Vertx;

public class Worldview implements Database {

    private Vertx vertx;

    /**
     * Constructor for Worldview
     * @param vertx pass the vertx context
     */

    public Worldview(Vertx vertx) {
        this.vertx = vertx;
    }

    @Override
    public WorldviewClient wv() {
        return new WorldviewClientHazelcast(vertx);
    }
}
