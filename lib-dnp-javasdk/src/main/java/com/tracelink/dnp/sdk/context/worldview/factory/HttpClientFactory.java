package com.tracelink.dnp.sdk.context.worldview.factory;

import java.net.http.HttpClient;

/**
 * HttpClientFactory produces singleton object of HttpClient
 */
public class HttpClientFactory {

    private volatile HttpClient httpClient;
    private static volatile HttpClientFactory instance;

    /**
     * Constructs object of HttpClientFactory
     */
    private HttpClientFactory() {
        httpClient = HttpClient.newBuilder()
                .build();
    }

    /**
     * Get singleton instance of HttpClientFactory
     * @return HttpClientFactory
     */
    public static synchronized HttpClientFactory getInstance() {
        if (instance == null) {
            instance = new HttpClientFactory();
        }
        return instance;
    }

    /**
     * Get HttpClient
     * @return HttpClient
     */
    public HttpClient getHttpClient() {
        return httpClient;
    }

}
