package com.tracelink.dnp.sdk.utils;

import com.networknt.schema.uri.URIFactory;
import com.networknt.schema.uri.URISchemeFactory;
import com.tracelink.dnp.sdk.context.ModuleType;

import java.net.URI;
import java.util.Map;

public class TlURISchemeFactory extends URISchemeFactory {

    private final ModuleType moduleType;
    private final String deployedAt;

    /**
     * Construct TlURISchemeFactory.
     *
     * @param uriFactories - URI factories map
     * @param moduleType   - Module type
     * @param deployedAt   - Deployment location
     */
    public TlURISchemeFactory(Map<String, URIFactory> uriFactories, ModuleType moduleType, String deployedAt) {
        super(uriFactories);

        this.moduleType = moduleType;
        this.deployedAt = deployedAt;
    }

    @Override
    public URI create(String uri) {
        System.out.printf("***** TlURISchemeFactory.create(uri) [%s]\n", uri);
        try {
            return super.create(uri);
        } catch (IllegalArgumentException ex) {
            return super.create(createUriForType(uri));
        }
    }

    @Override
    public URI create(URI baseURI, String segment) {
        System.out.printf("***** TlURISchemeFactory.create(baseURI, segment) [%s]:[%s]\n", baseURI, segment);
        try {
            return super.create(baseURI, segment);
        } catch (IllegalArgumentException ex) {
            return create(baseURI.toString());
        }
    }

    private String createUriForType(String type) {
        if (moduleType == ModuleType.JAVASCRIPT) {
            return "file:" + deployedAt + "/schemas/types/" + type;
        } else {
            return "resource:/schemas/types/" + type;
        }
    }
}
