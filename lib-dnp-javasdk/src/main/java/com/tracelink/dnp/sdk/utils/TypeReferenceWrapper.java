package com.tracelink.dnp.sdk.utils;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.reflect.TypeToken;

import java.lang.reflect.Type;

@SuppressWarnings("UnstableApiUsage")
public class TypeReferenceWrapper<X> extends TypeReference<X> {
    private final TypeToken<X> type;

    public TypeReferenceWrapper(TypeToken<X> type) {
        this.type = type;
    }

    public Type getType() {
        return type.getType();
    }
}