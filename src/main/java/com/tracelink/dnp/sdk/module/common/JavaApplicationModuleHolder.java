package com.tracelink.dnp.sdk.module.common;

import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.annotation.TLProxyEvent;
import com.tracelink.dnp.sdk.models.ProxyEvent;

import java.util.Arrays;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

public abstract class JavaApplicationModuleHolder implements TLApplicationModuleHolder {
    private Set<String> dataObjects = Set.of();
    private Set<String> nonPersistentObject = Set.of();
    private Set<ProxyEvent> proxyEvents = Set.of();
    private boolean linking = false;
    private Set<String> linkingOff = Set.of();

    protected JavaApplicationModuleHolder(Class<?> applicationModuleClass) {
        Optional.ofNullable(applicationModuleClass.getAnnotation(TLApplicationModule.class))
                .ifPresent(mod -> {
                    this.dataObjects = Set.of(mod.dataObjects());
                    this.nonPersistentObject = Set.of(mod.nonPersistentObject());
                    this.proxyEvents = Arrays.stream(mod.proxyEvents())
                            .map(this::toProxyEvent)
                            .collect(Collectors.toSet());
                    this.linking = mod.linking();
                    this.linkingOff = Set.of(mod.linkingOff());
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
    public Set<ProxyEvent> proxyEvents() {
        return proxyEvents;
    }

    @Override
    public boolean linking() {
        return linking;
    }

    @Override
    public Set<String> linkingOff() {
        return linkingOff;
    }

    private ProxyEvent toProxyEvent(TLProxyEvent proxyEvent) {
        return new ProxyEvent()
                .withInput(proxyEvent.input())
                .withOutput(proxyEvent.output())
                .withTargetAppName(proxyEvent.targetAppName());
    }
}
