package com.tracelink.dnp.sdk.appregister;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.annotation.TLConditionHandler;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.annotation.TLMPFDeciderErrorHandler;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.annotation.TLTransitionEventHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import io.reactivex.Single;

import java.lang.annotation.Annotation;
import java.util.List;
import java.util.stream.Collectors;

class JavaAnnotationScanner implements DnpScanner {

    private final AnnotationProcessor annotationProcessor;
    private final String jar;
    private final String basePackageName;
    private final ContextLogger logger;

    /**
     * Construct JavaAnnotationScanner.
     *
     * @param moduleContext       - Module context
     * @param annotationProcessor - Annotation processor
     * @param basePackageName     - Base package name
     * @param logger              - Context logger
     */
    JavaAnnotationScanner(ModuleContext moduleContext,
                          AnnotationProcessor annotationProcessor,
                          String basePackageName,
                          ContextLogger logger) {

        this.annotationProcessor = annotationProcessor;
        this.jar = moduleContext.getJar();
        this.basePackageName = basePackageName;
        this.logger = logger;
    }

    @Override
    public int getModelDefinitionVersion() {
        return 0;
    }

    @Override
    public Single<List<ScanRecord>> findApplicationModules() {
        return findAnnotatedClasses(TLApplicationModule.class).map(this::toScanRecords);
    }

    @Override
    public Single<List<ScanRecord>> findEventHandlers() {
        return findAnnotatedClasses(TLHandler.class).map(this::toScanRecords);
    }

    @Override
    public Single<List<ScanRecord>> findProxyHandlers() {
        return Single.just(Lists.newArrayList());
    }

    @Override
    public Single<List<ScanRecord>> findMessageHandlers() {
        return findAnnotatedClasses(TLMessageHandler.class).map(this::toScanRecords);
    }

    @Override
    public Single<List<ScanRecord>> findConditionHandlers() {
        return findAnnotatedClasses(TLConditionHandler.class).map(this::toScanRecords);
    }

    @Override
    public Single<List<ScanRecord>> findTransitionHandlers() {
        return findAnnotatedClasses(TLTransitionEventHandler.class).map(this::toScanRecords);
    }

    @Override
    public Single<List<ScanRecord>> findErrorMessageHandlers() {
        return findAnnotatedClasses(TLMPFDeciderErrorHandler.class).map(this::toScanRecords);
    }

    private Single<List<Class<?>>> findAnnotatedClasses(Class<? extends Annotation> clazz) {
        return annotationProcessor.findAnnotatedClasses(jar, basePackageName, clazz, logger)
                .doOnError(ex -> logger.error("Failed to load " + clazz.getSimpleName() + " classes", ex));
    }

    private List<ScanRecord> toScanRecords(List<Class<?>> classes) {
        return classes.stream().map(JavaClassScanRecord::new).collect(Collectors.toList());
    }
}
