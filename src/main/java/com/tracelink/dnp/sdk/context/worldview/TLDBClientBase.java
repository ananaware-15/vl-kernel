package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;

import java.util.Set;

/**
 * Base for shared functionalities for tldb client delegators.
 */
public abstract class TLDBClientBase {

    protected abstract WriteContext addDnpContext(WriteContext writeContext);

    protected abstract ReadContext addDnpContext(ReadContext readContext);

    protected abstract ContextLogger getContextLogger();

    protected abstract String getOwnerId();

    protected abstract String getAppName();

    protected abstract Set<String> getRequesterMemberships();

    // FIXME:
    //  In order to be compatible with Workflow changes, this client will inject dnpContext into each write context.
    //  Remove the injection after refactoring Workflow to dependent on the dnpContext directly in the client.
    protected TLDBDelegator.WriteContextPack packContext(WriteContext writeContext) {
        WriteContext newWriteContext = addDnpContext(writeContext);
        return new TLDBDelegator.WriteContextPack()
                .setWriteContext(newWriteContext)
                .setContextLogger(getContextLogger())
                .setOwnerId(getOwnerId())
                .setRequesterMemberships(getRequesterMemberships());
    }

    // FIXME:
    //  In order to be compatible with Workflow changes, this client will inject dnpContext into each read context.
    //  Remove the injection after refactoring Workflow to dependent on the dnpContext directly in the client.
    protected TLDBDelegator.ReadContextPack packContext(ReadContext readContext) {
        ReadContext newReadContext = addDnpContext(readContext);
        return new TLDBDelegator.ReadContextPack()
                .setReadContext(newReadContext)
                .setContextLogger(getContextLogger())
                .setOwnerId(getOwnerId())
                .setRequesterMemberships(getRequesterMemberships());
    }

    protected WriteContext.Builder copyWriteContext(WriteContext.Builder builder, WriteContext srcWriteContext) {
        return builder.setSkipVerChk(srcWriteContext.isSkipVerChk());
    }

    protected ReadContext.Builder copyReadContext(ReadContext.Builder builder, ReadContext srcReadContext) {
        return builder.setKeyOnly(srcReadContext.isKeyOnly()).setResultFields(srcReadContext.getResultFields());
    }
}
