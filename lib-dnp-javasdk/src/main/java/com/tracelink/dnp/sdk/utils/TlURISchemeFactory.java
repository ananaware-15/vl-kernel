package com.tracelink.dnp.sdk.utils;

import com.networknt.schema.uri.URIFactory;
import com.networknt.schema.uri.URISchemeFactory;

import java.net.URI;
import java.util.Map;

public class TlURISchemeFactory extends URISchemeFactory {

    private final String typeUriPrefix;

    /**
     * Construct TlURISchemeFactory.
     *
     * @param uriFactories - URI factories map
     * @param deployedAt   - Deployment location
     */
    public TlURISchemeFactory(Map<String, URIFactory> uriFactories, String deployedAt) {
        super(uriFactories);

        if (PropertiesUtils.isLocal()) {
            typeUriPrefix = "resource:/schemas/types/";
        } else {
            typeUriPrefix = "file:" + deployedAt + "/schemas/types/";
        }
    }

    @Override
    public URI create(String uri) {
        try {
            return super.create(uri);
        } catch (IllegalArgumentException ex) {
            return super.create(createUriForType(uri));
        }
    }

    @Override
    public URI create(URI baseURI, String segment) {
        try {
            return super.create(baseURI, segment);
        } catch (IllegalArgumentException ex) {
            return create(baseURI.toString());
        }
    }

    private String createUriForType(String type) {
        return typeUriPrefix + type;
    }
}
