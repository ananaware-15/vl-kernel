package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import org.graalvm.polyglot.HostAccess;
// TODO: Move to API

public class TLDBReadContext {
    private boolean keyOnly;

    @HostAccess.Export
    public TLDBReadContext() {}

    @HostAccess.Export
    public boolean isKeyOnly() {
        return this.keyOnly;
    }

    @HostAccess.Export
    public void setKeyOnly(boolean value) {
        this.keyOnly = value;
    }

    @HostAccess.Export
    public TLDBReadContext withKeyOnly(boolean value) {
        this.setKeyOnly(value);
        return this;
    }
}
