package com.tracelink.dnp.sdk.context.js;

import org.graalvm.polyglot.Value;

/**
 * A "thenable" interface, used to expose Java methods to JavaScript Promise objects.
 */
@FunctionalInterface
public interface JsPromise {
    void then(Value onResolve, Value onReject) ;
}
