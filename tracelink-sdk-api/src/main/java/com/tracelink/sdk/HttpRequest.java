package com.tracelink.sdk;

import java.util.stream.Stream;

public interface HttpRequest {

    String getBodyAsString();

    Stream getBodyAsStream();

    String getQueryParameter(String query);

    String getHeader(String name);

}
