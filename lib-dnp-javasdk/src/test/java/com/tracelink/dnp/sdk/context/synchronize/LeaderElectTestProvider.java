package com.tracelink.dnp.sdk.context.synchronize;

import com.google.auto.service.AutoService;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import com.tracelink.redisclient.leader.LeaderElectProvider;

import java.util.Map;

@AutoService(LeaderElectProvider.class)
public class LeaderElectTestProvider implements LeaderElectProvider {

    private final Map<String, LeaderElectClient> clients = Maps.newConcurrentMap();

    @Override
    public LeaderElectClient getClient(String name) {
        return clients.computeIfAbsent(name, LeaderElectTestClient::new);
    }
}
