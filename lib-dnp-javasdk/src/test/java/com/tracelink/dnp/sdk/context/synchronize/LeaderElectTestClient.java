package com.tracelink.dnp.sdk.context.synchronize;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import com.tracelink.dnp.api.context.synchronize.LeadershipAcquiredEventListener;
import com.tracelink.dnp.api.context.synchronize.LeadershipEventListener;
import com.tracelink.dnp.api.context.synchronize.LeadershipLostEventListener;
import com.tracelink.dnp.sdk.utils.TestUtils;

import java.util.List;

public class LeaderElectTestClient implements LeaderElectClient {

    private final String leaderName;
    private final String name;
    private final List<LeadershipEventListener> listeners = Lists.newArrayList();
    private boolean isLeader = false;

    public LeaderElectTestClient(String name) {
        this.leaderName = getLeaderName(name);
        this.name = name;
        if (name.contains(":")) {
            String[] parts = name.split(":");
            int sleepTime = Integer.parseInt(parts[1]);
            boolean newLeader = Boolean.parseBoolean(parts[2]);
            new Thread(() -> {
                TestUtils.sleep(sleepTime);
                setLeader(newLeader);
            }).start();
        }
    }

    @Override
    public LeaderElectClient addElectionListener(ElectionListener electionListener) {
        return addListener((LeadershipAcquiredEventListener) name -> electionListener.onElected());
    }

    public LeaderElectClient addListener(LeadershipEventListener listener) {
        listeners.add(listener);
        return this;
    }

    @Override
    public LeaderElectClient tryAcquire() {
        return this;
    }

    @Override
    public boolean isLeader() {
        return isLeader;
    }

    @Override
    public void close() {
        setLeader(false);
    }

    public String getName() {
        return name;
    }

    public void setLeader(boolean leader) {
        if (leader && !isLeader) {
            // Was not leader but became leader
            listeners.stream()
                    .filter(listener -> listener instanceof LeadershipAcquiredEventListener)
                    .map(LeadershipAcquiredEventListener.class::cast)
                    .forEach(listener -> listener.onAcquired(leaderName));
        } else if (isLeader && !leader) {
            // Was leader but lost leadership
            listeners.stream()
                    .filter(listener -> listener instanceof LeadershipLostEventListener)
                    .map(LeadershipLostEventListener.class::cast)
                    .forEach(listener -> listener.onLost(leaderName));
        }

        isLeader = leader;
    }

    private static String getLeaderName(String name) {
        String[] parts = name.split("\\.");
        return parts[parts.length - 1];
    }
}
