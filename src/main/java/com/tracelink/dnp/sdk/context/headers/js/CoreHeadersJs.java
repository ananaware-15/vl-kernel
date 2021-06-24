package com.tracelink.dnp.sdk.context.headers.js;

import com.tracelink.dnp.api.context.headers.CallStackEntry;
import com.tracelink.dnp.api.context.headers.CoreHeaders;
import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.api.context.headers.membership.accessrole.AccessRole;
import com.tracelink.dnp.api.util.TLCollection;
import com.tracelink.dnp.sdk.context.headers.membership.ApplicationMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.ProcessNetworkMembershipImpl;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import com.tracelink.dnp.sdk.utils.TLCollectionImpl;
import org.graalvm.polyglot.HostAccess;

import java.util.stream.Collectors;

public class CoreHeadersJs implements CoreHeaders {

    private final CoreHeaders delegate;
    private final JsWrapper jsWrapper;

    CoreHeadersJs(CoreHeaders delegate, JsWrapper jsWrapper) {
        this.delegate = delegate;
        this.jsWrapper = jsWrapper;
    }

    @Override
    @HostAccess.Export
    public String licensePlate() {
        return delegate.licensePlate();
    }

    @Override
    @HostAccess.Export
    public String localizationCode() {
        return delegate.localizationCode();
    }

    @Override
    @HostAccess.Export
    public String ownerId() {
        return delegate.ownerId();
    }

    @Override
    @HostAccess.Export
    public String userId() {
        return delegate.userId();
    }

    @Override
    @HostAccess.Export
    public String userEmail() {
        return delegate.userEmail();
    }

    @Override
    @HostAccess.Export
    public String networkNodeId() {
        return delegate.networkNodeId();
    }

    @Override
    @HostAccess.Export
    public String appName() {
        return delegate.appName();
    }

    @Override
    @HostAccess.Export
    public String dataSpace() {
        return delegate.dataSpace();
    }

    @Override
    @HostAccess.Export
    public String processNetworkId() {
        return delegate.processNetworkId();
    }

    @Override
    @HostAccess.Export
    public String partnerNetworkNodeId() {
        return delegate.partnerNetworkNodeId();
    }

    @Override
    @HostAccess.Export
    public String businessObjectTypeId() {
        return delegate.businessObjectTypeId();
    }

    @Override
    @HostAccess.Export
    public String contextualOwner() {
        return delegate.contextualOwner();
    }

    @Override
    @HostAccess.Export
    public TLCollection<CompanyMembership> companyMemberships() {
        var collection = (TLCollectionImpl<CompanyMembership>) delegate.companyMemberships();
        return new TLCollectionImpl<>(collection, jsWrapper);
    }

    @Override
    @HostAccess.Export
    public TLCollection<ApplicationMembership> applicationMemberships() {
        var memberships = delegate.applicationMemberships().stream()
                .map(am -> ApplicationMembershipImpl.from(am, jsWrapper))
                .collect(Collectors.toList());
        return new TLCollectionImpl<>(memberships, jsWrapper);
    }

    @Override
    @HostAccess.Export
    public TLCollection<ProcessNetworkMembership> processNetworkMemberships() {
        var memberships = delegate.processNetworkMemberships().stream()
                .map(pm -> ProcessNetworkMembershipImpl.from(pm, jsWrapper))
                .collect(Collectors.toList());
        return new TLCollectionImpl<>(memberships, jsWrapper);
    }

    @Override
    @HostAccess.Export
    public TLCollection<CallStackEntry> stack() {
        var collection = (TLCollectionImpl<CallStackEntry>) delegate.stack();
        return new TLCollectionImpl<>(collection, jsWrapper);
    }
}
