package com.tracelink.dnp.sdk.context;

import io.reactivex.Completable;

import java.util.Map;

public interface SchemaRepoObserver {

    ModuleContext getModuleContext();

    Completable update(SchemasRepo repo, String appName, Map<String, String> newItems, ModuleContext moduleContext);

    Completable remove(SchemasRepo repo, String appName);
}
