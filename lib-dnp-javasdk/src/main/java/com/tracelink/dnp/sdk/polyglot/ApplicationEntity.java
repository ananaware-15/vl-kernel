package com.tracelink.dnp.sdk.polyglot;

import java.nio.file.Path;
import java.util.List;

public class ApplicationEntity {

    private final Language language;
    private final String name;
    private final Path sourceFile;
    private final List<String> defaultExports;

    /**
     * Construct PolyglotApplicationEntity.
     *
     * @param language       - Language
     * @param name           - Entity name
     * @param sourceFile     - Path to source file
     * @param defaultExports - Functions to export from file if "exports" section is missing
     */
    public ApplicationEntity(Language language,
                             String name,
                             Path sourceFile,
                             List<String> defaultExports) {
        this.language = language;
        this.name = name;
        this.sourceFile = sourceFile;
        this.defaultExports = defaultExports;
    }

    /**
     * Get the entity language.
     *
     * @return Entity language
     */
    public Language getLanguage() {
        return language;
    }

    /**
     * Get the entity name.
     *
     * @return Entity name
     */
    public String getName() {
        return name;
    }

    /**
     * Build the Source object for this entity.
     *
     * @param fileSystem - The file system to use
     * @return PolyglotSource
     */
    public PolyglotSource buildSource(CachedFileSystem fileSystem) {
        CachedFile cacheFile = fileSystem.cacheFile(sourceFile, defaultExports);
        return PolyglotSource.builder()
                .withLanguage(language)
                .withPath(cacheFile.getPath())
                .withExports(cacheFile.getExports())
                .build();
    }
}
