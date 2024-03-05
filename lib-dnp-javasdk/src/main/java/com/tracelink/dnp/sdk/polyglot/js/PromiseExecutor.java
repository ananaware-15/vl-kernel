package com.tracelink.dnp.sdk.polyglot.js;

import org.graalvm.polyglot.Value;

@SuppressWarnings("unused")
@FunctionalInterface
public interface PromiseExecutor {
    void onPromiseCreation(Value onResolve, Value onReject);
}
