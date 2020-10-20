package com.tracelink.dnp.sdk.utils;

import com.fasterxml.jackson.databind.ObjectMapper;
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
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

public class JsonSchemaFactoryBuilder {
    private ObjectMapper objectMapper = new ObjectMapper();
    private String defaultMetaSchemaURI;
    private final Map<String, URIFactory> uriFactoryMap = new HashMap<String, URIFactory>();
    private final Map<String, URIFetcher> uriFetcherMap = new HashMap<String, URIFetcher>();
    private URNFactory urnFactory;
    private final Map<String, JsonMetaSchema> jsonMetaSchemas = new HashMap<String, JsonMetaSchema>();
    private final Map<String, String> uriMap = new HashMap<String, String>();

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
     * @param uriFactory the uri factory that will be used for the given schemes.
     * @param schemes    the scheme that the uri factory will be assocaited with.
     * @return this builder.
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
     * @param uriFetcher the uri fetcher that will be used for the given schemes.
     * @param schemes    the scheme that the uri fetcher will be assocaited with.
     * @return this builder.
     */
    public JsonSchemaFactoryBuilder uriFetcher(final URIFetcher uriFetcher, final String... schemes) {
        for (final String scheme : schemes) {
            this.uriFetcherMap.put(scheme, uriFetcher);
        }
        return this;
    }

    public JsonSchemaFactoryBuilder addMetaSchema(final JsonMetaSchema jsonMetaSchema) {
        this.jsonMetaSchemas.put(jsonMetaSchema.getUri(), jsonMetaSchema);
        return this;
    }

    public JsonSchemaFactoryBuilder addMetaSchemas(final Collection<? extends JsonMetaSchema> jsonMetaSchemas) {
        for (JsonMetaSchema jsonMetaSchema : jsonMetaSchemas) {
            this.jsonMetaSchemas.put(jsonMetaSchema.getUri(), jsonMetaSchema);
        }
        return this;
    }

    public JsonSchemaFactoryBuilder addUriMappings(final Map<String, String> map) {
        this.uriMap.putAll(map);
        return this;
    }

    public JsonSchemaFactoryBuilder addUrnFactory(URNFactory urnFactory) {
        this.urnFactory = urnFactory;
        return this;
    }

    public JsonSchemaFactory build() throws SchemaValidationException {
        // create builtin keywords with (custom) formats.
        Constructor constructor = JsonSchemaFactory.class.getConstructors()[0];
        constructor.setAccessible(true);

        try {
            return (JsonSchemaFactory) constructor.newInstance(
                    objectMapper == null ? new ObjectMapper() : objectMapper,
                    defaultMetaSchemaURI,
                    new TLURISchemeFactory(uriFactoryMap),
                    new URISchemeFetcher(uriFetcherMap),
                    urnFactory,
                    jsonMetaSchemas,
                    uriMap
            );
        } catch (InstantiationException | IllegalAccessException | InvocationTargetException e) {
           throw new SchemaValidationException(e.getMessage());
        }
    }

    public static JsonSchemaFactoryBuilder builder() {
        return new JsonSchemaFactoryBuilder();
    }

    public static JsonSchemaFactory getDefault() throws SchemaValidationException {
        JsonMetaSchema metaSchema = JsonMetaSchema.getV4();
        return builder()
                .defaultMetaSchemaURI(metaSchema.getUri())
                .addMetaSchema(metaSchema)
                .build();
    }
}
