package com.tracelink.dnp.sdk.context.synchronize;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import com.tracelink.dnp.sdk.utils.TestUtils;

import java.util.List;

public class LeaderElectTestClient implements LeaderElectClient {

    private final String name;
    private final List<ElectionListener> listeners = Lists.newArrayList();
    private boolean isLeader = false;

    public LeaderElectTestClient(String name) {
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
        listeners.add(electionListener);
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
        if (leader) {
            listeners.forEach(ElectionListener::onElected);
        }
        isLeader = leader;
    }
}
