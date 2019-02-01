package com.tracelink.sdk.context;

import java.util.List;

public interface EventHeaders {

    String getHeader(String key, String dflt);

    List<String> getHeaderKeys();

}
