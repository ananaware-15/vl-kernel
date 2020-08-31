package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteOptions;
import org.graalvm.polyglot.HostAccess;

/**
 * TLDB Write Context
 */
public class TLDBWriteContext {
    private boolean createIfNotExist;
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
     * Is create if not exist.
     * @return true if creating if not exist.
     */
    @HostAccess.Export
    public boolean isCreateIfNotExist() {
        return this.createIfNotExist;
    }

    /**
     * Sets create if not exist.
     * @param createIfNotExist - The value to set createIfNotExist.
     */
    @HostAccess.Export
    public void setCreateIfNotExist(boolean createIfNotExist) {
        this.createIfNotExist = createIfNotExist;
    }

    /**
     * Builds TLDBWriteContext createIfNotExist parameter.
     * @param value - The value to set createIfNotExist.
     * @return TLDBWriteContext
     */
    @HostAccess.Export
    public TLDBWriteContext withCreateIfNotExist(boolean value) {
        this.setCreateIfNotExist(value);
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

    /**
     * Converts external TLDB Write Context to WriteOptions.
     * @return WriteOptions
     */
    public WriteOptions toWriteOptions() {
        WriteOptions writeOptions = new WriteOptions();
        writeOptions.setCreateIfNotExist(this.createIfNotExist);
        writeOptions.setSkipVerChk(this.skipVerChk);
        return  writeOptions;
    }
}
