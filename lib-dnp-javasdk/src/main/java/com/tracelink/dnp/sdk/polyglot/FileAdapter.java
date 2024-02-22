package com.tracelink.dnp.sdk.polyglot;

import java.util.List;

public interface FileAdapter {

    /**
     * Get the language this file adapter supports.
     *
     * @return Language
     */
    Language getLanguage();

    /**
     * Get the list of file extensions this adapter supports.
     *
     * @return List of file extensions
     */
    List<String> supportedFileExtensions();

    /**
     * Adapt file.
     *
     * @param fileContents   - File contents
     * @param defaultExports - Default exports, if missing from file
     * @return Adapted file
     */
    AdaptFileResult adaptFile(String fileContents, List<String> defaultExports);
}
