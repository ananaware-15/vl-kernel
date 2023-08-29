package com.tracelink.dnp.sdk.context.synchronize.rx;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import com.tracelink.dnp.api.context.synchronize.Uniqueness;
import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import com.tracelink.dnp.api.context.synchronize.rx.SynchronizationClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.synchronize.LeaderElectCollection;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.redisclient.leader.LeaderElectRegistry;
import com.tracelink.redisclient.lock.LockRegistry;

import java.util.Arrays;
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
    public LeaderElectClient leader(String leaderName, EnumSet<Uniqueness> leaderUniqueness) {
        String name = getClientName(leaderName, leaderUniqueness);
        String fullName = moduleContext.getAppName() + "." + name;

        LeaderElectCollection collection = ModuleCollection.getItem(moduleContext, LeaderElectCollection.class);
        LeaderElectClient client = collection.computeIfAbsent(fullName, LeaderElectRegistry.getProvider()::getClient);

        MetricRegistry metricRegistry = ModuleCollection.getItem(moduleContext, MetricRegistry.class);
        metricRegistry.gauge("leader." + name + ".state", client, cl -> cl.isLeader() ? 1 : 0);
        return client;
    }

    /**
     * Get the lock client by name and uniqueness.
     *
     * @param lockName       - Lock name
     * @param lockUniqueness - Lock uniqueness
     * @return LockClientRx
     */
    @Override
    public LockClientRx lock(String lockName, EnumSet<Uniqueness> lockUniqueness) {
        System.out.printf("LOCK : SynchronizationClientRxImpl 1 lock(%s, %s)\n", lockName, lockUniqueness);
        String name = getClientName(lockName, lockUniqueness);
        System.out.printf("LOCK : SynchronizationClientRxImpl 2 %s\n", name);
        String fullName = moduleContext.getAppName() + "." + name;
        System.out.printf("LOCK : SynchronizationClientRxImpl 3 %s\n", fullName);
        return LockRegistry.getProvider().getClient(fullName);
    }

    private String getClientName(String clientName, EnumSet<Uniqueness> uniquenesses) {
        uniquenesses = Optional.ofNullable(uniquenesses).orElse(EnumSet.allOf(Uniqueness.class));
        List<String> nameParts = Lists.newArrayList();
        if (uniquenesses.contains(Uniqueness.MANIFEST)) {
            nameParts.add(moduleContext.getManifestId());
        }
        if (uniquenesses.contains(Uniqueness.MODULE)) {
            nameParts.add(moduleContext.getModuleName());
        }
        if (uniquenesses.contains(Uniqueness.VERSION)) {
            nameParts.add(moduleContext.getBuildName());
        }

        nameParts.add(clientName);
        return String.join(".", nameParts);
    }
}
