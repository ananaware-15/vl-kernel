package com.tracelink.dnp.sdk.context.headers.membership;

import com.tracelink.dnp.api.context.headers.membership.AccessRole;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;

import java.util.ArrayList;
import java.util.List;

public class ProcessNetworkMembershipImpl implements ProcessNetworkMembership {

    private String id;
    private String processNetworkId;
    private String processNetworkName;
    private String networkNodeId;
    private String processNetworkOwnerNetworkNodeId;
    private Boolean active;
    private List<AccessRole> roles = new ArrayList<>();

    public String id() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public ProcessNetworkMembershipImpl withId(String id) {
        this.id = id;
        return this;
    }

    public String processNetworkId() {
        return processNetworkId;
    }

    public void setProcessNetworkId(String processNetworkId) {
        this.processNetworkId = processNetworkId;
    }

    public ProcessNetworkMembershipImpl withProcessNetworkId(String processNetworkId) {
        this.processNetworkId = processNetworkId;
        return this;
    }

    public String processNetworkName() {
        return processNetworkName;
    }

    public void setProcessNetworkName(String processNetworkName) {
        this.processNetworkName = processNetworkName;
    }

    public ProcessNetworkMembershipImpl withProcessNetworkName(String processNetworkName) {
        this.processNetworkName = processNetworkName;
        return this;
    }

    public String networkNodeId() {
        return networkNodeId;
    }

    public void setNetworkNodeId(String networkNodeId) {
        this.networkNodeId = networkNodeId;
    }

    public ProcessNetworkMembershipImpl withNetworkNodeId(String networkNodeId) {
        this.networkNodeId = networkNodeId;
        return this;
    }

    public String processNetworkOwnerNetworkNodeId() {
        return processNetworkOwnerNetworkNodeId;
    }

    public void setProcessNetworkOwnerNetworkNodeId(String processNetworkOwnerNetworkNodeId) {
        this.processNetworkOwnerNetworkNodeId = processNetworkOwnerNetworkNodeId;
    }

    public ProcessNetworkMembershipImpl withProcessNetworkOwnerNetworkNodeId(String processNetworkOwnerNetworkNodeId) {
        this.processNetworkOwnerNetworkNodeId = processNetworkOwnerNetworkNodeId;
        return this;
    }

    public Boolean active() {
        return active;
    }

    public void setActive(Boolean active) {
        this.active = active;
    }

    public ProcessNetworkMembershipImpl withActive(Boolean active) {
        this.active = active;
        return this;
    }

    public List<AccessRole> roles() {
        return roles;
    }

    public void setRoles(List<AccessRole> roles) {
        this.roles = roles;
    }

    public ProcessNetworkMembershipImpl withRoles(List<AccessRole> roles) {
        this.roles = roles;
        return this;
    }
}
