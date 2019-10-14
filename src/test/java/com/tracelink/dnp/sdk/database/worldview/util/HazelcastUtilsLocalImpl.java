/*
 * Copyright (c) 2019 TraceLink, Inc All Rights Reserved
 * User: nyang
 * Date: 2019-04-16
 */

package com.tracelink.dnp.sdk.database.worldview.util;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.config.GroupConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.impl.hazelcast.HazelcastUtils;
import io.vertx.reactivex.core.Vertx;

public class HazelcastUtilsLocalImpl extends HazelcastUtils {

    HazelcastInstance hazelcastInstance;

    public HazelcastUtilsLocalImpl(Vertx vertx) {
        super(vertx);
        hazelcastInstance = Hazelcast.newHazelcastInstance();
    }

    @Override
    public Try<HazelcastInstance> getHCInstance() {
        logger.info("GETTING HAZELCAST INSTANCE");
        ClientConfig config = new ClientConfig();
        GroupConfig groupConfig = config.getGroupConfig();
        groupConfig.setName("dev");
        groupConfig.setPassword("dev-pass");
        return Try.success(HazelcastClient.newHazelcastClient(config));
    }

    public void shutdownHazelcastInstance() {
        hazelcastInstance.shutdown();
    }
}
