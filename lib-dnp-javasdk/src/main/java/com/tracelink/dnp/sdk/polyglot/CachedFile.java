package com.tracelink.dnp.sdk.polyglot;

import java.nio.file.Path;
import java.util.Collections;
import java.util.List;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class CachedFile {
    private final String id;
    private final Path path;
    private final List<String> exports;

    /**
     * Construct CachedFile.
     *
     * @param path - File path
     */
    public CachedFile(Path path) {
        this(path, Collections.emptyList());
    }

    /**
     * Construct CachedFile.
     *
     * @param path    - File path
     * @param exports - File export list
     */
    public CachedFile(Path path, List<String> exports) {
        this.id = uuid();
        this.path = path;
        this.exports = exports;
    }

    public String getId() {
        return id;
    }

    public Path getPath() {
        return path;
    }

    public List<String> getExports() {
        return exports;
    }
}
