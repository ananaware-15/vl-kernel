package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;

/**
 * Base for shared functionalities for tldb client delegators.
 */
public abstract class TLDBClientBase {

    protected WriteContext.Builder copyWriteContext(WriteContext.Builder builder, WriteContext srcWriteContext) {
        return builder.setSkipVerChk(srcWriteContext.isSkipVerChk());
    }

    protected ReadContext.Builder copyReadContext(ReadContext.Builder builder, ReadContext srcReadContext) {
        return builder.setKeyOnly(srcReadContext.isKeyOnly()).setResultFields(srcReadContext.getResultFields());
    }
}
