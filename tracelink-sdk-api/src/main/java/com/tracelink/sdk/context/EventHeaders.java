package com.tracelink.sdk.context;

import java.util.List;

/**
 Header information for the event.
 */
public interface EventHeaders {

    String getHeader(String key, String dflt);

    List<String> getHeaderKeys();

}
