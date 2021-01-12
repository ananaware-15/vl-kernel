package com.tracelink.dnp.sdk.module.common;

import com.google.common.collect.ImmutableSet;
import com.tracelink.dnp.api.annotation.TLApplicationModule;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

public abstract class JavaApplicationModuleHolder implements TLApplicationModuleHolder {
    private Set<String> dataObjects = Set.of();
    private Set<String> nonPersistentObject = Set.of();
    private boolean linking = false;
    private Set<String> linkingOff = Set.of();

    protected JavaApplicationModuleHolder(Class<?> applicationModuleClass) {
        Optional.ofNullable(applicationModuleClass.getAnnotation(TLApplicationModule.class))
                .ifPresent(mod -> {
                    this.dataObjects = ImmutableSet.copyOf(mod.dataObjects());
                    this.nonPersistentObject = ImmutableSet.copyOf(mod.nonPersistentObject());
                    this.linking = mod.linking();
                    this.linkingOff = ImmutableSet.copyOf(mod.linkingOff());
                });
    }

    @Override
    public Set<String> dataObjects() {
        return dataObjects;
    }

    @Override
    public Set<String> nonPersistentObject() {
        return nonPersistentObject;
    }

    @Override
    public boolean linking() {
        return linking;
    }

    @Override
    public Set<String> linkingOff() {
        return linkingOff;
    }
}
