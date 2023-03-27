package com.tracelink.dnp.sdk.polyglot;

import java.nio.file.Path;
import java.util.Collections;
import java.util.List;

public class CachedFile {
    private final Path path;
    private final List<String> exports;

    public CachedFile(Path path) {
        this(path, Collections.emptyList());
    }

    public CachedFile(Path path, List<String> exports) {
        this.path = path;
        this.exports = exports;
    }

    public Path getPath() {
        return path;
    }

    public List<String> getExports() {
        return exports;
    }
}
