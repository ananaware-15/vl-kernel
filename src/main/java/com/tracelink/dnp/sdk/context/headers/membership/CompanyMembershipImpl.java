package com.tracelink.dnp.sdk.context.headers.membership;

import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import org.graalvm.polyglot.HostAccess;

public class CompanyMembershipImpl implements CompanyMembership {

    private String id;
    private String name;
    private String networkNodeId;
    private Boolean active;

    @Override
    @HostAccess.Export
    public String id() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public CompanyMembershipImpl withId(String id) {
        this.id = id;
        return this;
    }

    @Override
    @HostAccess.Export
    public String name() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public CompanyMembershipImpl withName(String name) {
        this.name = name;
        return this;
    }

    @Override
    @HostAccess.Export
    public String networkNodeId() {
        return networkNodeId;
    }

    public void setNetworkNodeId(String networkNodeId) {
        this.networkNodeId = networkNodeId;
    }

    public CompanyMembershipImpl withNetworkNodeId(String networkNodeId) {
        this.networkNodeId = networkNodeId;
        return this;
    }
}
