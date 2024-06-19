package com.tracelink.dnp.sdk.context.worldview.factory;

import java.net.http.HttpClient;

public class HttpClientFactory {

    private HttpClient httpClient;
    private static HttpClientFactory instance;

    // Private constructor to prevent instantiation
    private HttpClientFactory() {
        httpClient = HttpClient.newBuilder()
                .build();
    }

    // Public method to provide access to the instance
    public static synchronized HttpClientFactory getInstance() {
        if (instance == null) {
            instance = new HttpClientFactory();
        }
        return instance;
    }

    // Public method to get the HttpClient instance
    public HttpClient getHttpClient() {
        return httpClient;
    }

}
