package com.tracelink.dnp.sdk.context;

import java.util.Map;

public interface SchemaRepoObserver {

    void update(SchemasRepo repo, String appName, Map<String, String> newItems);

    void remove(SchemasRepo repo, String appName);
}
