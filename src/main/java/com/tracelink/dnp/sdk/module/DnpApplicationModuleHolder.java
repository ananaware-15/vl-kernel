package com.tracelink.dnp.sdk.module;

import com.tracelink.dnp.api.module.DnpApplicationModule;

public class DnpApplicationModuleHolder {
    private final DnpApplicationModule applicationModule;

    private DnpApplicationModuleHolder(DnpApplicationModuleHolderBuilder builder) {
        this.applicationModule = builder.applicationModule;
    }

    public DnpApplicationModule getApplicationModule() {
        return this.applicationModule;
    }

    @Override
    public String toString() {
        return "Application Module: " + applicationModule.getClass().getName();
    }

    public static DnpApplicationModuleHolderBuilder builder() {
        return new DnpApplicationModuleHolderBuilder();
    }

    public static final class DnpApplicationModuleHolderBuilder {
        private DnpApplicationModule applicationModule;

        private DnpApplicationModuleHolderBuilder() {
        }

        public DnpApplicationModuleHolderBuilder withApplicationModule(DnpApplicationModule applicationModule) {
            this.applicationModule = applicationModule;
            return this;
        }

        public DnpApplicationModuleHolder build() {
            return new DnpApplicationModuleHolder(this);
        }
    }
}
