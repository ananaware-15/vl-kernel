package com.sdk.context;

import com.sun.tools.javac.util.List;

public interface Configuration {
    String getValue(String key, String dflt);
    int getValue(String key, int dflt);
    boolean getValue(String key, boolean dflt);
}
