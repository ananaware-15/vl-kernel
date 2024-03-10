package com.tracelink.dnp.sdk.polyglot;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.parser.Json;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

public class ApplicationEntity<T> {

    private final Language language;
    private final String name;
    private final Path sourceFile;
    private final List<String> defaultExports;
    private final Class<T> responseType;
    private String cacheId;
    private PolyglotSource polyglotSource;

    static {
        registerTLObjectDeserializer();
    }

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
     * Gets response type.
     *
     * @return the response type
     */
    public Class<T> getResponseType() {
        return responseType;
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

    /**
     * Registers a specialized Deserializer for TLObject class because it is an interface and by default
     * the mapper fails to deserialize the TLObject class.
     */
    private static void registerTLObjectDeserializer() {
        SimpleModule simpleModule = new SimpleModule();
        simpleModule.addDeserializer(TLObject.class, new TLObjectDeserializer());
        Json.IMPL.getMapper().registerModule(simpleModule);
    }

    private static class TLObjectDeserializer extends StdDeserializer<TLObject> {
        protected TLObjectDeserializer() {
            super(TLObject.class);
        }

        @Override
        public TLObject deserialize(JsonParser parser, DeserializationContext ctxt) throws IOException {
            JsonNode node = parser.readValueAsTree();
            return Objects.isNull(node)
                    ? new GenericTLObject()
                    : Json.convertValue(node, GenericTLObject.class).orElseThrow(IOException::new);
        }
    }
}
