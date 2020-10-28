package com.tracelink.dnp.sdk.utils;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Maps;
import com.networknt.schema.JsonMetaSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.uri.ClasspathURLFactory;
import com.networknt.schema.uri.ClasspathURLFetcher;
import com.networknt.schema.uri.URIFactory;
import com.networknt.schema.uri.URIFetcher;
import com.networknt.schema.uri.URISchemeFactory;
import com.networknt.schema.uri.URISchemeFetcher;
import com.networknt.schema.uri.URLFactory;
import com.networknt.schema.uri.URLFetcher;
import com.networknt.schema.urn.URNFactory;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.utils.functional.Try;

import java.lang.reflect.Constructor;
import java.util.Collection;
import java.util.Map;

public class JsonSchemaFactoryBuilder {
    private ObjectMapper objectMapper = new ObjectMapper();
    private String defaultMetaSchemaURI;
    private final Map<String, URIFactory> uriFactoryMap = Maps.newHashMap();
    private final Map<String, URIFetcher> uriFetcherMap = Maps.newHashMap();
    private URNFactory urnFactory;
    private final Map<String, JsonMetaSchema> jsonMetaSchemas = Maps.newHashMap();
    private final Map<String, String> uriMap = Maps.newHashMap();
    private ModuleType moduleType;
    private String deployedAt;

    /**
     * Construct a new JsonSchemaFactoryBuilder.
     */
    public JsonSchemaFactoryBuilder() {
        // Adds support for creating {@link URL}s.
        final URIFactory urlFactory = new URLFactory();
        for (final String scheme : URLFactory.SUPPORTED_SCHEMES) {
            this.uriFactoryMap.put(scheme, urlFactory);
        }

        // Adds support for fetching with {@link URL}s.
        final URIFetcher urlFetcher = new URLFetcher();
        for (final String scheme : URLFetcher.SUPPORTED_SCHEMES) {
            this.uriFetcherMap.put(scheme, urlFetcher);
        }

        // Adds support for creating and fetching with classpath {@link URL}s.
        final URIFactory classpathURLFactory = new ClasspathURLFactory();
        final URIFetcher classpathURLFetcher = new ClasspathURLFetcher();
        for (final String scheme : ClasspathURLFactory.SUPPORTED_SCHEMES) {
            this.uriFactoryMap.put(scheme, classpathURLFactory);
            this.uriFetcherMap.put(scheme, classpathURLFetcher);
        }
    }

    public JsonSchemaFactoryBuilder objectMapper(final ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
        return this;
    }

    public JsonSchemaFactoryBuilder defaultMetaSchemaURI(final String defaultMetaSchemaURI) {
        this.defaultMetaSchemaURI = defaultMetaSchemaURI;
        return this;
    }

    /**
     * Maps a number of schemes to a {@link URIFactory}.
     *
     * @param uriFactory - The uri factory that will be used for the given schemes
     * @param schemes    - The scheme that the uri factory will be associated with
     * @return This builder, for chaining
     */
    public JsonSchemaFactoryBuilder uriFactory(final URIFactory uriFactory, final String... schemes) {
        for (final String scheme : schemes) {
            this.uriFactoryMap.put(scheme, uriFactory);
        }
        return this;
    }

    /**
     * Maps a number of schemes to a {@link URIFetcher}.
     *
     * @param uriFetcher - The uri fetcher that will be used for the given schemes
     * @param schemes    - The scheme that the uri fetcher will be assocaited with
     * @return This builder, for chaining
     */
    public JsonSchemaFactoryBuilder uriFetcher(final URIFetcher uriFetcher, final String... schemes) {
        for (final String scheme : schemes) {
            this.uriFetcherMap.put(scheme, uriFetcher);
        }
        return this;
    }

    /**
     * Add meta schema.
     *
     * @param jsonMetaSchema - JSON meta schema
     * @return This builder, for chaining
     */
    public JsonSchemaFactoryBuilder addMetaSchema(final JsonMetaSchema jsonMetaSchema) {
        this.jsonMetaSchemas.put(jsonMetaSchema.getUri(), jsonMetaSchema);
        return this;
    }

    /**
     * Add meta schemas.
     *
     * @param jsonMetaSchemas - JSON meta schemas
     * @return This builder, for chaining
     */
    public JsonSchemaFactoryBuilder addMetaSchemas(final Collection<? extends JsonMetaSchema> jsonMetaSchemas) {
        for (JsonMetaSchema jsonMetaSchema : jsonMetaSchemas) {
            this.jsonMetaSchemas.put(jsonMetaSchema.getUri(), jsonMetaSchema);
        }
        return this;
    }

    /**
     * Add URI mappings.
     *
     * @param map - URI mappings
     * @return This builder, for chaining
     */
    public JsonSchemaFactoryBuilder addUriMappings(final Map<String, String> map) {
        this.uriMap.putAll(map);
        return this;
    }

    /**
     * Add URN factory.
     *
     * @param urnFactory - URN factory
     * @return This builder, for chaining
     */
    public JsonSchemaFactoryBuilder addUrnFactory(URNFactory urnFactory) {
        this.urnFactory = urnFactory;
        return this;
    }

    public JsonSchemaFactoryBuilder moduleType(ModuleType moduleType) {
        this.moduleType = moduleType;
        return this;
    }

    public JsonSchemaFactoryBuilder deployedAt(String deployedAt) {
        this.deployedAt = deployedAt;
        return this;
    }

    /**
     * Build a new instance of a JSON schema factory.
     *
     * @return JSON schema factory
     * @throws SchemaValidationException - Error creating factory
     */
    public JsonSchemaFactory build() throws SchemaValidationException {
        return Try.of(() -> {
            // create builtin keywords with (custom) formats.
            Constructor<JsonSchemaFactory> constructor =
                    JsonSchemaFactory.class.getDeclaredConstructor(ObjectMapper.class,
                            String.class,
                            URISchemeFactory.class,
                            URISchemeFetcher.class,
                            URNFactory.class,
                            Map.class,
                            Map.class);
            constructor.setAccessible(true);

            return constructor.newInstance(
                    objectMapper == null ? new ObjectMapper() : objectMapper,
                    defaultMetaSchemaURI,
                    new TlURISchemeFactory(uriFactoryMap, moduleType, deployedAt),
                    new URISchemeFetcher(uriFetcherMap),
                    urnFactory,
                    jsonMetaSchemas,
                    uriMap);
        }).orElseThrow(ex -> new SchemaValidationException(ex.getMessage(), ex));
    }

    /**
     * Create a new instance of a factory builder.
     *
     * @return New JSON schema factory builder
     */
    public static JsonSchemaFactoryBuilder builder() {
        return new JsonSchemaFactoryBuilder();
    }

    /**
     * Get the default JSON schema factory.
     *
     * @param moduleType - Module type
     * @param deployedAt - Deployment location
     * @return Default JSON schema factory
     * @throws SchemaValidationException - Error creating factory
     */
    public static JsonSchemaFactory getDefault(ModuleType moduleType, String deployedAt)
            throws SchemaValidationException {

        JsonMetaSchema metaSchema = JsonMetaSchema.getV4();
        return builder()
                .defaultMetaSchemaURI(metaSchema.getUri())
                .addMetaSchema(metaSchema)
                .moduleType(moduleType)
                .deployedAt(deployedAt)
                .build();
    }
}
