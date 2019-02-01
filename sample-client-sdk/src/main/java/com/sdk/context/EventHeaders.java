package com.sdk.context;

import com.sun.tools.javac.util.List;

public interface EventHeaders {

    String getHeader(String key, String dflt);

    List<String> getHeaderKeys();

}
