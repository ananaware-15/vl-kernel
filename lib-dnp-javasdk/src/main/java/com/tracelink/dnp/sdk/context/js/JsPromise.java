package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.sdk.annotations.js.JsClass;
import org.graalvm.polyglot.Value;

/**
 * A "thenable" interface, used to expose Java methods to JavaScript Promise objects.
 */
@JsClass(displayName = "Promise", isGeneric = true)
@FunctionalInterface
public interface JsPromise {
    void then(Value onResolve, Value onReject) ;
}
