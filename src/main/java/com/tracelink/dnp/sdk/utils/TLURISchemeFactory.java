package com.tracelink.dnp.sdk.utils;

import com.networknt.schema.uri.URIFactory;
import com.networknt.schema.uri.URISchemeFactory;

import java.net.URI;
import java.util.Map;

public class TLURISchemeFactory extends URISchemeFactory {
    public TLURISchemeFactory(Map<String, URIFactory> uriFactories) {
        super(uriFactories);
    }

    private URIFactory getFactory(final String scheme) {
        final URIFactory uriFactory = this.getURIFactories().get(scheme);
        if (uriFactory == null) {
            throw new IllegalArgumentException(String.format("Unsupported URI scheme encountered: %s", scheme));
        }
        return uriFactory;
    }

    @Override
    public URI create(URI baseURI, String segment) {
        try {
            return super.create(baseURI, segment);
        } catch (IllegalArgumentException illegalArgumentException) {
            String scheme = baseURI.getScheme();
            final URIFactory uriFactory = this.getFactory(scheme);
            return uriFactory.create(baseURI, segment);
        }
    }
}
