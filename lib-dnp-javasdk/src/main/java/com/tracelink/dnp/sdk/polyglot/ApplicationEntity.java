package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.parser.Json;

import java.nio.file.Path;
import java.util.List;

public class ApplicationEntity<T> {

    private final Language language;
    private final String name;
    private final Path sourceFile;
    private final List<String> defaultExports;
    private final Class<T> responseType;
    private String cacheId;
    private PolyglotSource polyglotSource;

    /**
     * Construct ApplicationEntity.
     *
     * @param language         - Language
     * @param name             - Entity name
     * @param moduleContext    - Module context, for the deployment location
     * @param relativeFileName - File name relative to deployment location
     * @param defaultExports   - Functions to export from file if "exports" section is missing
     * @param responseType     - Response type class
     */
    public ApplicationEntity(Language language,
                             String name,
                             ModuleContext moduleContext,
                             String relativeFileName,
                             List<String> defaultExports,
                             Class<T> responseType) {
        this(language, name, Path.of(moduleContext.getDeployedAt(), relativeFileName), defaultExports, responseType);
    }

    /**
     * Construct ApplicationEntity.
     *
     * @param language       - Language
     * @param name           - Entity name
     * @param sourceFile     - Path to source file
     * @param defaultExports - Functions to export from file if "exports" section is missing
     * @param responseType   - Response type class
     */
    public ApplicationEntity(Language language,
                             String name,
                             Path sourceFile,
                             List<String> defaultExports,
                             Class<T> responseType) {
        this.language = language;
        this.name = name;
        this.sourceFile = sourceFile;
        this.defaultExports = defaultExports;
        this.responseType = responseType;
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
        if (!cacheFile.getId().equals(cacheId)) {
            polyglotSource = PolyglotSource.builder()
                    .withLanguage(language)
                    .withPath(cacheFile.getPath())
                    .withExports(cacheFile.getExports())
                    .build();
            cacheId = cacheFile.getId();
        }

        return polyglotSource;
    }

    /**
     * Decode execute response.
     *
     * @param response - Execute response
     * @return Decoded value
     */
    public T decodeResponse(String response) {
        return Json.decodeValue(response, responseType).orElseThrow(RuntimeException::new);
    }
}
