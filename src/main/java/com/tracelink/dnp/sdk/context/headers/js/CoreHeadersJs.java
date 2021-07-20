package com.tracelink.dnp.sdk.context.headers.js;

import com.tracelink.dnp.api.context.headers.CallStackEntry;
import com.tracelink.dnp.api.context.headers.CoreHeaders;
import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.api.util.TLCollection;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.headers.CallStackEntryImpl;
import com.tracelink.dnp.sdk.context.headers.membership.ApplicationMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.CompanyMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.ProcessNetworkMembershipImpl;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import com.tracelink.dnp.sdk.models.TLCollectionImpl;
import org.graalvm.polyglot.HostAccess;

import java.util.stream.Collectors;

public class CoreHeadersJs implements CoreHeaders {

    private final CoreHeaders delegate;
    private final JsWrapper jsWrapper;

    CoreHeadersJs(CoreHeaders delegate, JsWrapper jsWrapper) {
        this.delegate = delegate;
        this.jsWrapper = jsWrapper;
    }

    @JsFunction(description = "License plate",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "License plate"))
    @Override
    @HostAccess.Export
    public String licensePlate() {
        return delegate.licensePlate();
    }

    @JsFunction(description = "Localization code",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Localization code"))
    @Override
    @HostAccess.Export
    public String localizationCode() {
        return delegate.localizationCode();
    }

    @JsFunction(description = "The Owner ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Owner ID"))
    @Override
    @HostAccess.Export
    public String ownerId() {
        return delegate.ownerId();
    }

    @JsFunction(description = "The User ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "User ID"))
    @Override
    @HostAccess.Export
    public String userId() {
        return delegate.userId();
    }

    @JsFunction(description = "The User's email",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "User email"))
    @Override
    @HostAccess.Export
    public String userEmail() {
        return delegate.userEmail();
    }

    @JsFunction(description = "The network node ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Network node ID"))
    @Override
    @HostAccess.Export
    public String networkNodeId() {
        return delegate.networkNodeId();
    }

    @JsFunction(description = "The name of the current application",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Current application name"))
    @Override
    @HostAccess.Export
    public String appName() {
        return delegate.appName();
    }

    @JsFunction(description = "The current data space",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Data space"))
    @Override
    @HostAccess.Export
    public String dataSpace() {
        return delegate.dataSpace();
    }

    @JsFunction(description = "The process network ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Process network ID"))
    @Override
    @HostAccess.Export
    public String processNetworkId() {
        return delegate.processNetworkId();
    }

    @JsFunction(description = "The partner network node ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Partner network node ID"))
    @Override
    @HostAccess.Export
    public String partnerNetworkNodeId() {
        return delegate.partnerNetworkNodeId();
    }

    @JsFunction(description = "The business object type ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Business object type ID"))
    @Override
    @HostAccess.Export
    public String businessObjectTypeId() {
        return delegate.businessObjectTypeId();
    }

    @JsFunction(description = "The contextual owner",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Contextual owner ID"))
    @Override
    @HostAccess.Export
    public String contextualOwner() {
        return delegate.contextualOwner();
    }

    @JsFunction(description = "The company memberships",
            parameters = {},
            returnType = @JsReturnType(type = TLCollectionImpl.class,
                    genericType = CompanyMembershipImpl.class,
                    description = "The company memberships"))
    @Override
    @HostAccess.Export
    public TLCollection<CompanyMembership> companyMemberships() {
        var collection = (TLCollectionImpl<CompanyMembership>) delegate.companyMemberships();
        return new TLCollectionImpl<>(collection, jsWrapper);
    }

    @JsFunction(description = "The application memberships",
            parameters = {},
            returnType = @JsReturnType(type = TLCollectionImpl.class,
                    genericType = ApplicationMembershipImpl.class,
                    description = "The application memberships"))
    @Override
    @HostAccess.Export
    public TLCollection<ApplicationMembership> applicationMemberships() {
        var memberships = delegate.applicationMemberships().stream()
                .map(am -> ApplicationMembershipImpl.from(am, jsWrapper))
                .collect(Collectors.toList());
        return new TLCollectionImpl<>(memberships, jsWrapper);
    }

    @JsFunction(description = "The process network memberships",
            parameters = {},
            returnType = @JsReturnType(type = TLCollectionImpl.class,
                    genericType = ProcessNetworkMembershipImpl.class,
                    description = "The ProcessNetworkMembershipImpl network memberships"))
    @Override
    @HostAccess.Export
    public TLCollection<ProcessNetworkMembership> processNetworkMemberships() {
        var memberships = delegate.processNetworkMemberships().stream()
                .map(pm -> ProcessNetworkMembershipImpl.from(pm, jsWrapper))
                .collect(Collectors.toList());
        return new TLCollectionImpl<>(memberships, jsWrapper);
    }

    @JsFunction(description = "The call stack",
            parameters = {},
            returnType = @JsReturnType(type = TLCollectionImpl.class,
                    genericType = CallStackEntryImpl.class,
                    description = "The call stack"))
    @Override
    @HostAccess.Export
    public TLCollection<CallStackEntry> stack() {
        var collection = (TLCollectionImpl<CallStackEntry>) delegate.stack();
        return new TLCollectionImpl<>(collection, jsWrapper);
    }
}
