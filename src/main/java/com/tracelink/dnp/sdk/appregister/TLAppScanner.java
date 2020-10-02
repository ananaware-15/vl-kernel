package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.ListUtils;

import java.util.List;

public class TLAppScanner {

    private final DnpScanner javaFinder;
    private final DnpScanner jsFinder;

    /**
     * Construct a new TLAppScanner.
     *
     * @param vertx               - Current Vertx instance
     * @param moduleContext       - Module context
     * @param annotationProcessor - Annotation processor
     * @param basePackageName     - Base package name
     * @param logger              - Context logger
     */
    public TLAppScanner(Vertx vertx,
                        ModuleContext moduleContext,
                        AnnotationProcessor annotationProcessor,
                        String basePackageName,
                        ContextLogger logger) {

        javaFinder = new JavaAnnotationScanner(vertx, moduleContext, annotationProcessor, basePackageName, logger);
        jsFinder = new JsDefinitionReader(moduleContext, logger);
    }

    /**
     * Perform a scan.
     *
     * @return Scan results
     */
    public Single<TLAppScannerResults> performScan() {
        Single<List<ScanRecord>> appModules = Single.zip(javaFinder.findApplicationModules(),
                jsFinder.findApplicationModules(), ListUtils::union);

        Single<List<ScanRecord>> eventHandlers = Single.zip(javaFinder.findEventHandlers(),
                jsFinder.findEventHandlers(), ListUtils::union);

        Single<List<ScanRecord>> messageHandlers = Single.zip(javaFinder.findMessageHandlers(),
                jsFinder.findMessageHandlers(), ListUtils::union);

        Single<List<ScanRecord>> conditionHandlers = Single.zip(javaFinder.findConditionHandlers(),
                jsFinder.findConditionHandlers(), ListUtils::union);

        Single<List<ScanRecord>> transitionHandlers = Single.zip(javaFinder.findTransitionHandlers(),
                jsFinder.findTransitionHandlers(), ListUtils::union);

        return Single.zip(appModules, eventHandlers, messageHandlers, conditionHandlers, transitionHandlers,
                (modules, events, messages, conditions, transitions) -> new TLAppScannerResults()
                        .withAppModules(modules)
                        .withEventHandlers(events)
                        .withMessageHandlers(messages)
                        .withConditionHandlers(conditions)
                        .withTransitionHandlers(transitions));
    }
}
