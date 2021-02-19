package com.tracelink.dnp.sdk.context.headers.membership;

import com.tracelink.dnp.api.context.headers.membership.AccessRole;
import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;

import java.util.ArrayList;
import java.util.List;

public class ApplicationMembershipImpl implements ApplicationMembership {

    private String id;
    private String serviceId;
    private String networkNodeId;
    private String applicationName;
    private String applicationOwnerNetworkNodeId;
    private Boolean active;
    private List<AccessRole> roles = new ArrayList<>();

    public String id() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public ApplicationMembershipImpl withId(String id) {
        this.id = id;
        return this;
    }

    public String serviceId() {
        return serviceId;
    }

    public void setServiceId(String serviceId) {
        this.serviceId = serviceId;
    }

    public ApplicationMembershipImpl withServiceId(String serviceId) {
        this.serviceId = serviceId;
        return this;
    }

    public String networkNodeId() {
        return networkNodeId;
    }

    public void setNetworkNodeId(String networkNodeId) {
        this.networkNodeId = networkNodeId;
    }

    public ApplicationMembershipImpl withNetworkNodeId(String networkNodeId) {
        this.networkNodeId = networkNodeId;
        return this;
    }

    public String applicationName() {
        return applicationName;
    }

    public void setApplicationName(String applicationName) {
        this.applicationName = applicationName;
    }

    public ApplicationMembershipImpl withApplicationName(String applicationName) {
        this.applicationName = applicationName;
        return this;
    }

    public String applicationOwnerNetworkNodeId() {
        return applicationOwnerNetworkNodeId;
    }

    public void setApplicationOwnerNetworkNodeId(String applicationOwnerNetworkNodeId) {
        this.applicationOwnerNetworkNodeId = applicationOwnerNetworkNodeId;
    }

    public ApplicationMembershipImpl withApplicationOwnerNetworkNodeId(String applicationOwnerNetworkNodeId) {
        this.applicationOwnerNetworkNodeId = applicationOwnerNetworkNodeId;
        return this;
    }

    public Boolean active() {
        return active;
    }

    public void setActive(Boolean active) {
        this.active = active;
    }

    public ApplicationMembershipImpl withActive(Boolean active) {
        this.active = active;
        return this;
    }

    public List<AccessRole> roles() {
        return roles;
    }

    public void setRoles(List<AccessRole> roles) {
        this.roles = roles;
    }

    public ApplicationMembershipImpl withRoles(List<AccessRole> roles) {
        this.roles = roles;
        return this;
    }
}
