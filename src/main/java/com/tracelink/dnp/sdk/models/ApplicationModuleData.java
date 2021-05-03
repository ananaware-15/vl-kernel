package com.tracelink.dnp.sdk.models;

import com.tracelink.dnp.api.ApplicationModule;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.module.common.JavaApplicationModuleHolder;
import io.reactivex.Completable;
import org.apache.commons.lang3.NotImplementedException;

public class ApplicationModuleData extends JavaApplicationModuleHolder {

    private final Class<?> clazz;
    private final ApplicationModule applicationModule;

    private ApplicationModuleData(ApplicationModuleDataBuilder builder) {
        super(builder.clazz);
        this.clazz = builder.clazz;
        this.applicationModule = builder.applicationModule;
    }

    public Class<?> clazz() {
        return clazz;
    }

    public ApplicationModule applicationModule() {
        return applicationModule;
    }

    public static ApplicationModuleDataBuilder builder() {
        return new ApplicationModuleDataBuilder();
    }

    @Override
    public Completable onStart(TLContext context) {
        return Completable.error(new NotImplementedException("Not used by legacy code path"));
    }

    @Override
    public Completable onConfigChange(TLContext context) {
        return Completable.error(new NotImplementedException("Not used by legacy code path"));
    }

    @Override
    public Completable onHealthCheck(TLContext context) {
        return Completable.error(new NotImplementedException("Not used by legacy code path"));
    }

    @Override
    public Completable onFinish(TLContext context) {
        return Completable.error(new NotImplementedException("Not used by legacy code path"));
    }

    @Override
    public String toString() {
        return "Application Module: " + applicationModule.getClass().getName();
    }

    public static final class ApplicationModuleDataBuilder {
        private Class<?> clazz;
        private ApplicationModule applicationModule;

        private ApplicationModuleDataBuilder() {
        }

        public ApplicationModuleDataBuilder withClazz(Class<?> clazz) {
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
}
