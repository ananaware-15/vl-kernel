package com.tracelink.dnp.sdk.context.synchronize;

import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;

public class LeaderElectTestClient implements LeaderElectClient {

    private final String name;
    private boolean isLeader = false;

    public LeaderElectTestClient(String name) {
        this.name = name;
    }

    @Override
    public LeaderElectClient addElectionListener(ElectionListener electionListener) {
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
    }

    public String getName() {
        return name;
    }

    public void setLeader(boolean leader) {
        isLeader = leader;
    }
}
