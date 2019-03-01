package com.tracelink.tde.sdk.models;

import com.tracelink.tde.api.ApplicationModule;

public class ApplicationModuleData {

    private final Class clazz;
    private final ApplicationModule applicationModule;

    private ApplicationModuleData(ApplicationModuleDataBuilder builder) {
        this.clazz = builder.clazz;
        this.applicationModule = builder.applicationModule;
    }

    public Class clazz() {
        return clazz;
    }

    public ApplicationModule applicationModule() {
        return applicationModule;
    }

    public static ApplicationModuleDataBuilder builder() {
        return new ApplicationModuleDataBuilder();
    }

    public static final class ApplicationModuleDataBuilder {
        private Class clazz;
        private ApplicationModule applicationModule;

        private ApplicationModuleDataBuilder() {
        }

        public ApplicationModuleDataBuilder withClazz(Class clazz) {
            this.clazz = clazz;
            return this;
        }

        public ApplicationModuleDataBuilder withApplicationModule(ApplicationModule applicationModule) {
            this.applicationModule = applicationModule;
            return this;
        }

        public ApplicationModuleData build() {
            return new ApplicationModuleData(this);
        }
    }

    @Override
    public String toString() {
        return "Application Module: " + applicationModule.getClass().getName();
    }
}
