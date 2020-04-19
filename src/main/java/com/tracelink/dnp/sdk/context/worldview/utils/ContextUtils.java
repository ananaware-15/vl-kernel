package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.context.TLDBContext;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.wv.common.model.context.ReadContext;
import com.tracelink.wv.common.model.context.WriteContext;
import com.tracelink.wv.common.model.misc.ConsistencyMode;

public class ContextUtils {

    /**
    * generate a context with a child LP.
    *
    * @param writeContext - given writeContext
    * @return writeContext - writeContext with a child LP
    */
    public static WriteContext getChildWriteContext(WriteContext writeContext) {
        if (writeContext == null) {
            // create a default context with default logger
            WriteContext defaultContext = new WriteContext();
            return new WriteContext(defaultContext.getLogger().createChildLogger());
        } else if (writeContext.getLogger() == null) {
            ContextLogger logger = DnpLoggerFactory.builder(null)
                    .createLogger(ReadContext.class)
                    .createChildLogger();
            writeContext.setLogger(logger);
            return writeContext;
        } else {
            return new WriteContext(writeContext.getLogger().createChildLogger());
        }
    }

    /**
     * generate a default context with a child LP.
     *
     * @return writeContext - writeContext with a child LP
     */
    public static WriteContext getChildWriteContext() {
        WriteContext defaultContext = new WriteContext();
        return new WriteContext(defaultContext.getLogger().createChildLogger());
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
        if (readContext == null) {
            // create a default context with default logger
            ReadContext defaultContext = new ReadContext();
            return new ReadContext(defaultContext.getLogger().createChildLogger());
        } else if (readContext.getLogger() == null) {
            ContextLogger logger = DnpLoggerFactory.builder(null)
                    .createLogger(ReadContext.class)
                    .createChildLogger();
            readContext.setLogger(logger);
            return readContext;
        } else {
            return new ReadContext(readContext.getLogger().createChildLogger());
        }
    }

    /**
     * generate a default context with a child LP.
     *
     * @return readContext - readContext with a child LP
     */
    public static ReadContext getChildReadContext() {
        ReadContext defaultContext = new ReadContext();
        return new ReadContext(defaultContext.getLogger().createChildLogger());
    }

    /**
     * generate a default child context with given consistencyMode and isKeyOnly
     *
     * @param consistencyMode - given consistencyMode
     * @param isKeyOnly - given isKeyOnly
     * @return readContext
     */
    public static ReadContext getChildReadContext(ConsistencyMode consistencyMode, boolean isKeyOnly) {
        ReadContext defaultContext = new ReadContext();
        ReadContext readContext = new ReadContext(defaultContext.getLogger().createChildLogger());
        readContext.setConsistencyMode(consistencyMode);
        readContext.setKeyOnly(isKeyOnly);
        return readContext;
    }

    /**
     * generate a child context with given readContext, consistencyMode and isKeyOnly
     *
     * @param context - given readContext
     * @param consistencyMode - given consistencyMode
     * @param isKeyOnly - given isKeyOnly
     * @return readContext
     */
    public static ReadContext getChildReadContext(ReadContext context,
                                                  ConsistencyMode consistencyMode,
                                                  boolean isKeyOnly) {
        ReadContext readContext = new ReadContext(context.getLogger().createChildLogger());
        readContext.setConsistencyMode(consistencyMode);
        readContext.setKeyOnly(isKeyOnly);
        return readContext;
    }
}
