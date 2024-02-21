package com.tracelink.dnp.sdk.polyglot;

import org.graalvm.polyglot.Value;

public interface StructuredClone {
    Object cloneObject(Value objToBeCloned);
}
