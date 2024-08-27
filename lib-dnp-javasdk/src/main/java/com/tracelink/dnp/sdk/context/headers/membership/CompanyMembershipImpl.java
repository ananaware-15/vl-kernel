package com.tracelink.dnp.sdk.context.headers.membership;

import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "CompanyMembership")
public class CompanyMembershipImpl implements CompanyMembership {

    private String id;
    private String name;
    private String networkNodeId;

    /**
     * Map a CompanyMembership from the format AuthZ uses to build the token into the Opus API format.
     *
     * @param authzCompanyMembership - Company Membership in AuthZ flavor
     * @return Company Membership in API flavor
     */
    public static CompanyMembership from(
            com.tracelink.dnp.pojos.authorization.tokenv4.CompanyMembership authzCompanyMembership) {
        return new CompanyMembershipImpl()
                .withId(authzCompanyMembership.getId())
                .withName(authzCompanyMembership.getName())
                .withNetworkNodeId(authzCompanyMembership.getNetworkNodeId());
    }

    @Override
    @JsFunction(description = "Get the membership ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Membership ID"))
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
    @JsFunction(description = "Get the membership name",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Membership name"))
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
    @JsFunction(description = "Get the Network Node ID associated with the membership",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Network node ID"))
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
