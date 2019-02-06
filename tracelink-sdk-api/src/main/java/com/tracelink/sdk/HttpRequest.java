package com.tracelink.sdk;

public interface HttpRequest {

    String getBodyAsString();

    String getQueryParameter(String query);

    String getHeader(String name);

}
