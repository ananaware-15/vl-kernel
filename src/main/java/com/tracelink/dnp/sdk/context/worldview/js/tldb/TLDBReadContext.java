package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import org.graalvm.polyglot.HostAccess;

import java.util.Set;

/**
 * The TLDB read context.
 */
public class TLDBReadContext {
    private Set<String> resultFields;
    private boolean keyOnly = false;

    /**
     * Read context constructor.
     */
    @HostAccess.Export
    public TLDBReadContext() {}

    /**
     * Gets isKeyOnly.
     * @return - value of keyOnly.
     */
    @HostAccess.Export
    public boolean isKeyOnly() {
        return this.keyOnly;
    }

    /**
     * Sets keyOnly.
     * @param value - value to set keyOnly.
     */
    @HostAccess.Export
    public void setKeyOnly(boolean value) {
        this.keyOnly = value;
    }

    /**
     * Builds TLDBReadContext keyOnly parameter.
     * @param value - The value to set keyOnly
     * @return TLDBReadContext
     */
    @HostAccess.Export
    public TLDBReadContext withKeyOnly(boolean value) {
        this.setKeyOnly(value);
        return this;
    }

    /**
     * Gets the result fields.
     * @return - set of result fields.
     */
    @HostAccess.Export
    public Set<String> getResultFields() {
        return this.resultFields;
    }

    /**
     * Sets the result fields.
     * @param resultFields - The result fields.
     */
    @HostAccess.Export
    public void setResultFields(Set<String> resultFields) {
        this.resultFields = resultFields;
    }

    /**
     * Builds TLDBReadContext resultFields parameter.
     * @param resultFields - The value to set resultFields
     * @return TLDBReadContext
     */
    @HostAccess.Export
    public TLDBReadContext withResultFields(Set<String> resultFields) {
        this.setResultFields(resultFields);
        return this;
    }

    /**
     * Converts external TLDB Read Context to internal.
     * @return ReadContext
     */
    public ReadContext toInternal() {
        return ReadContext.builder()
                .setKeyOnly(this.isKeyOnly())
                .setResultFields(this.getResultFields())
                .build();
    }
}
