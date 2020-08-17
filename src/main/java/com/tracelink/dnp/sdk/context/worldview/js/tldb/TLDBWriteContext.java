package com.tracelink.dnp.sdk.context.worldview.js.tldb;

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
}
