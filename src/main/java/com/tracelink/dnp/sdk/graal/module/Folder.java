package com.tracelink.dnp.sdk.graal.module;

public interface Folder {
    Folder getParent();

    String getPath();

    String getFile(String name);

    Folder getFolder(String name);
}
