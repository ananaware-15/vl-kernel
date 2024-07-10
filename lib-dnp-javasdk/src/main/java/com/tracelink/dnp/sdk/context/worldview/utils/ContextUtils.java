package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.wv.utils.common.model.context.ReadContext;
import com.tracelink.wv.utils.common.model.context.WriteContext;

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
            ContextLogger logger = DnpLoggerFactory.builder()
                    .createLogger("TLDBClient")
                    .createChildLogger();
            writeContext.setLogger(logger);
            return writeContext;
        } else {
            // TODO: disable child logger creation for now as it's an expensive operation. Enable it in the future.
            // writeContext.setLogger(writeContext.getLogger().createChildLogger());
            return writeContext;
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
     * @param readContext - given readContext
     * @return readContext - readContext with a child LP
     */
    public static ReadContext getChildReadContext(ReadContext readContext) {
        if (readContext == null) {
            // create a default context with default logger
            ReadContext defaultContext = new ReadContext();
            return new ReadContext(defaultContext.getLogger().createChildLogger());
        } else if (readContext.getLogger() == null) {
            ContextLogger logger = DnpLoggerFactory.builder()
                    .createLogger("TLDBClient")
                    .createChildLogger();
            readContext.setLogger(logger);
            return readContext;
        } else {
            // TODO: disable child logger creation for now as it's an expensive operation. Enable it in the future.
            // readContext.setLogger(readContext.getLogger().createChildLogger());
            return readContext;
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
}
