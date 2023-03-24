package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.ObjectUtils;

import java.lang.annotation.Annotation;
import java.util.List;

public class ApplicationCoordinatorBuilder {

    private Language language;
    private Vertx vertx;
    private ModuleContext moduleContext;
    private VerticleMessenger messenger;
    private CachedFileSystem fileSystem;
    private ContextLogger logger;
    private List<Class<? extends Annotation>> allowAccess;

    public Language getLanguage() {
        return language;
    }

    public ApplicationCoordinatorBuilder withLanguage(Language language) {
        this.language = language;
        return this;
    }

    public Vertx getVertx() {
        return vertx;
    }

    public ApplicationCoordinatorBuilder withVertx(Vertx vertx) {
        this.vertx = vertx;
        return this;
    }

    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    public ApplicationCoordinatorBuilder withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    public VerticleMessenger getMessenger() {
        return messenger;
    }

    public ApplicationCoordinatorBuilder withMessenger(VerticleMessenger messenger) {
        this.messenger = messenger;
        return this;
    }

    public CachedFileSystem getFileSystem() {
        return fileSystem;
    }

    public ApplicationCoordinatorBuilder withFileSystem(CachedFileSystem fileSystem) {
        this.fileSystem = fileSystem;
        return this;
    }

    public ContextLogger getLogger() {
        return logger;
    }

    public ApplicationCoordinatorBuilder withLogger(ContextLogger logger) {
        this.logger = logger;
        return this;
    }

    public List<Class<? extends Annotation>> getAllowAccess() {
        return allowAccess;
    }

    public ApplicationCoordinatorBuilder withAllowAccess(List<Class<? extends Annotation>> allowAccess) {
        this.allowAccess = allowAccess;
        return this;
    }

    /**
     * Build an ApplicationCoordinator.
     *
     * @return ApplicationCoordinator
     */
    public Try<ApplicationCoordinator> build() {
        return Try.of(() -> {
            if (!ObjectUtils.allNotNull(language, vertx, moduleContext, fileSystem, logger)) {
                throw new IllegalArgumentException(
                        "language, vertx, moduleContext, fileSystem, and logger are all required");
            }

            return new ApplicationCoordinator(this);
        });
    }
}
