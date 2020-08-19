package com.tracelink.dnp.sdk.graal.module;

public abstract class AbstractFolder implements Folder {
    private final Folder parent;
    private final String path;

    protected AbstractFolder(Folder parent, String path) {
        this.parent = parent;
        this.path = path;
    }

    public Folder getParent() {
        return parent;
    }

    public String getPath() {
        return path;
    }
}
