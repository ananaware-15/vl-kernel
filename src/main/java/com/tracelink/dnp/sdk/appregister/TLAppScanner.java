package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.Schedulers;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.ListUtils;

import java.util.List;

public class TLAppScanner {

    private final DnpScanner javaScanner;
    private final DnpScanner jsScanner;
    private final ProxyEventsReader proxyEventsReader;
    private final ModuleContext moduleContext;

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

        javaScanner = new JavaAnnotationScanner(vertx, moduleContext, annotationProcessor, basePackageName, logger);
        jsScanner = new JsDefinitionReader(moduleContext, logger);
        proxyEventsReader = new ProxyEventsReader(vertx, moduleContext, annotationProcessor);
        this.moduleContext = moduleContext;
    }

    /**
     * Perform a scan.
     *
     * @return Scan results
     */
    public Single<TLAppScannerResults> performScan() {
        Single<List<ScanRecord>> appModules = Single.zip(javaScanner.findApplicationModules(),
                jsScanner.findApplicationModules(), ListUtils::union)
                .subscribeOn(Schedulers.get(moduleContext).io());

        Single<List<ScanRecord>> eventHandlers = Single.zip(javaScanner.findEventHandlers(),
                jsScanner.findEventHandlers(), ListUtils::union);

        Single<List<ScanRecord>> proxyEventHandlers = proxyEventsReader.findProxyEventHandlers();

        Single<List<ScanRecord>> messageHandlers = Single.zip(javaScanner.findMessageHandlers(),
                jsScanner.findMessageHandlers(), ListUtils::union);

        Single<List<ScanRecord>> conditionHandlers = Single.zip(javaScanner.findConditionHandlers(),
                jsScanner.findConditionHandlers(), ListUtils::union);

        Single<List<ScanRecord>> transitionHandlers = Single.zip(javaScanner.findTransitionHandlers(),
                jsScanner.findTransitionHandlers(), ListUtils::union);

        return Single.zip(appModules, eventHandlers, proxyEventHandlers, messageHandlers,
                conditionHandlers, transitionHandlers,
                (modules, events, proxies, messages, conditions, transitions) -> new TLAppScannerResults()
                        .withAppModules(modules)
                        .withEventHandlers(events)
                        .withProxyHandlers(proxies)
                        .withMessageHandlers(messages)
                        .withConditionHandlers(conditions)
                        .withTransitionHandlers(transitions))
                .subscribeOn(Schedulers.get(moduleContext).io());
    }
}
