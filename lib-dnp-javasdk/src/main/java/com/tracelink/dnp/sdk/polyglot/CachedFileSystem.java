package com.tracelink.dnp.sdk.polyglot;

import org.graalvm.polyglot.io.FileSystem;

import java.nio.file.Path;
import java.util.List;

public interface CachedFileSystem extends FileSystem {

    /**
     * Get the root directory.
     *
     * @return Root directory
     */
    Path getRootDirectory();

    /**
     * Get the directory that stores public imports.
     *
     * @return Import directory
     */
    Path getImportDirectory();

    /**
     * Copy file to cache, converting it in the process.
     *
     * @param path           - Path to file to cache
     * @param defaultExports - Functions to export from file if "module.exports" is missing
     * @return Path of cached file
     */
    CachedFile cacheFile(Path path, List<String> defaultExports);

    /**
     * Get file from cache, adding it if required.
     *
     * @param path - Path to file to cache
     * @return Path of cached file
     */
    CachedFile getCachedFile(Path path);

    /**
     * Remove file from cache.
     *
     * @param path - Path to file
     */
    void invalidateCacheFile(Path path);

    /**
     * Clear the file system cache.
     */
    void clearCache();
}
