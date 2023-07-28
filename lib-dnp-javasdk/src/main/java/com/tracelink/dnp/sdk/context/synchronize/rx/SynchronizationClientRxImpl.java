package com.tracelink.dnp.sdk.context.synchronize.rx;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import com.tracelink.dnp.api.context.synchronize.rx.SynchronizationClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.synchronize.LeaderElectCollection;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.redisclient.leader.LeaderElectRegistry;

import java.util.EnumSet;
import java.util.List;
import java.util.Optional;

public class SynchronizationClientRxImpl implements SynchronizationClientRx {

    private final ModuleContext moduleContext;

    public SynchronizationClientRxImpl(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
    }

    /**
     * Get the leader elect client by name and uniqueness.
     *
     * @param leaderName       - Leader name
     * @param leaderUniqueness - Leader uniqueness
     * @return LeaderElectClient
     */
    @Override
    public LeaderElectClient leader(String leaderName, EnumSet<LeaderUniqueness> leaderUniqueness) {
        leaderUniqueness = Optional.ofNullable(leaderUniqueness).orElse(EnumSet.allOf(LeaderUniqueness.class));
        List<String> nameParts = Lists.newArrayList();
        if (leaderUniqueness.contains(LeaderUniqueness.MANIFEST)) {
            nameParts.add(moduleContext.getManifestId());
        }
        if (leaderUniqueness.contains(LeaderUniqueness.MODULE)) {
            nameParts.add(moduleContext.getModuleName());
        }
        if (leaderUniqueness.contains(LeaderUniqueness.VERSION)) {
            nameParts.add(moduleContext.getBuildName());
        }

        nameParts.add(leaderName);
        return getClient(String.join(".", nameParts));
    }


    private LeaderElectClient getClient(String name) {
        String fullName = moduleContext.getAppName() + "." + name;

        LeaderElectCollection collection = ModuleCollection.getItem(moduleContext, LeaderElectCollection.class);
        LeaderElectClient client = collection.computeIfAbsent(fullName, LeaderElectRegistry.getProvider()::getClient);

        MetricRegistry metricRegistry = ModuleCollection.getItem(moduleContext, MetricRegistry.class);
        metricRegistry.gauge("leader." + name + ".state", client, cl -> cl.isLeader() ? 1 : 0);
        return client;
    }
}
