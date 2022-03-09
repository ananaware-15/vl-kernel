package com.tracelink.dnp.sdk.appregister;

import io.reactivex.Single;

import java.util.List;

interface DnpScanner {

    int getModelDefinitionVersion();

    Single<List<ScanRecord>> findApplicationModules();

    Single<List<ScanRecord>> findEventHandlers();

    Single<List<ScanRecord>> findProxyHandlers();

    Single<List<ScanRecord>> findMessageHandlers();

    Single<List<ScanRecord>> findConditionHandlers();

    Single<List<ScanRecord>> findTransitionHandlers();

    Single<List<ScanRecord>> findErrorMessageHandlers();
}
