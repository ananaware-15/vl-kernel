package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;

import java.util.Set;

/**
 * Base for shared functionalities for tldb client delegators.
 */
public abstract class TLDBClientBase {

    protected abstract ContextLogger getContextLogger();

    protected abstract String getUserId();

    protected abstract String getOwnerId();

    protected abstract String getContextualOwnerId();

    protected abstract String getProcessNetworkId();

    protected abstract String getAppName();

    protected abstract Set<String> getRequesterMemberships();

    protected abstract boolean isLinking();

    protected abstract Set<String> getLinkingOff();

    protected TLDBDelegator.WriteContextPack packContext(WriteContext writeContext) {
        return new TLDBDelegator.WriteContextPack()
                .setWriteContext(writeContext)
                .setContextLogger(getContextLogger())
                .setUserId(getUserId())
                .setOwnerId(getOwnerId())
                .setContextualOwnerId(getContextualOwnerId())
                .setProcessNetworkId(getProcessNetworkId())
                .setRequesterMemberships(getRequesterMemberships())
                .setLinking(isLinking())
                .setLinkingOff(getLinkingOff());
    }

    protected TLDBDelegator.ReadContextPack packContext(ReadContext readContext) {
        return new TLDBDelegator.ReadContextPack()
                .setReadContext(readContext)
                .setContextLogger(getContextLogger())
                .setUserId(getUserId())
                .setOwnerId(getOwnerId())
                .setContextualOwnerId(getContextualOwnerId())
                .setProcessNetworkId(getProcessNetworkId())
                .setRequesterMemberships(getRequesterMemberships())
                .setLinking(isLinking())
                .setLinkingOff(getLinkingOff());
    }
}
