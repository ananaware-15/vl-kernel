package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.worldview.tldb.context.TLDBContext;
import com.tracelink.wv.common.model.context.ReadContext;
import com.tracelink.wv.common.model.context.WriteContext;

public class ContextUtils {

    /**
    * generate a context with a child LP.
    *
    * @param writeContext - given writeContext
    * @return writeContext - writeContext with a child LP
    */
    public static WriteContext getChildWriteContext(WriteContext writeContext) {
        if (writeContext == null || writeContext.getLogger() == null) {
            // create a default context with default logger
            WriteContext defaultContext = new WriteContext();
            return new WriteContext(defaultContext.getLogger().createChildLogger());
        } else {
            return new WriteContext(writeContext.getLogger().createChildLogger());
        }
    }

    /**
     * generate a context with a child LP.
     *
     * @param tldbContext - given tldbContext
     * @return writeContext - writeContext with a child LP
     */
    public static WriteContext genChildWriteContext(TLDBContext tldbContext) {
        if (tldbContext == null || tldbContext.getContextLogger() == null) {
            // create a default context with default logger
            WriteContext defaultContext = new WriteContext();
            return new WriteContext(defaultContext.getLogger().createChildLogger());
        } else {
            return new WriteContext(tldbContext.getContextLogger().createChildLogger());
        }
    }

    /**
     * generate a context with a child LP.
     *
     * @param readContext - given readContext
     * @return readContext - readContext with a child LP
     */
    public static ReadContext getChildReadContext(ReadContext readContext) {
        if (readContext == null || readContext.getLogger() == null) {
            // create a default context with default logger
            ReadContext defaultContext = new ReadContext();
            return new ReadContext(defaultContext.getLogger().createChildLogger());
        } else {
            return new ReadContext(readContext.getLogger().createChildLogger());
        }
    }
}
