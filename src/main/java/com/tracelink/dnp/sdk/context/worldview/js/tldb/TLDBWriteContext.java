package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import org.graalvm.polyglot.HostAccess;

/**
 * TLDB Write Context
 */
public class TLDBWriteContext {
    private boolean skipVerChk = false;

    /**
     * Write context constructor.
     */
    @HostAccess.Export
    public TLDBWriteContext() {}

    /**
     * Is skip version check.
     * @return true if skipping version check. Defaults to false.
     */
    @HostAccess.Export
    public boolean isSkipVerChk() {
        return this.skipVerChk;
    }

    /**
     * Sets skip version check.
     * @param value - The value.
     */
    @HostAccess.Export
    public void setSkipVerChk(boolean value) {
        this.skipVerChk = value;
    }

    /**
     * Builds TLDBWriteContext skipVerChk parameter.
     * @param value - The value to set skipVerChk
     * @return TLDBWriteContext
     */
    @HostAccess.Export
    public TLDBWriteContext withSkipVerChk(boolean value) {
        this.setSkipVerChk(value);
        return this;
    }

    /**
     * Converts external TLDB Write Context to internal.
     * @return WriteContext
     */
    public WriteContext toInternal() {
        return WriteContext.builder()
                .setSkipVerChk(this.isSkipVerChk())
                .build();
    }
}
