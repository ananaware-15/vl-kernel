package com.tracelink.dnp.sdk.appregister;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

public class TLAppScanner {

    private final DnpScanner javaScanner;   // Needed until all apps update to Maven plugin 3.8.0
    private final DnpScanner javaReader;
    private final DnpScanner jsReader;
    private final ProxyEventsReader proxyEventsReader;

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

        javaScanner = new JavaAnnotationScanner(moduleContext, annotationProcessor, basePackageName, logger);
        javaReader = new JavaDefinitionReader(moduleContext, logger);
        jsReader = new JsDefinitionReader(moduleContext, logger);
        proxyEventsReader = new ProxyEventsReader(vertx, moduleContext, annotationProcessor, logger);
    }

    /**
     * Perform a scan.
     *
     * @return Scan results
     */
    public Single<TLAppScannerResults> performScan() {
        Single<List<ScanRecord>> appModules = Single.zip(
                javaReader.findApplicationModules(),
                jsReader.findApplicationModules(),
                TLAppScanner::union)
                .flatMap(list -> compatibilitySupport(list, javaScanner::findApplicationModules));

        Single<List<ScanRecord>> eventHandlers = Single.zip(
                javaReader.findEventHandlers(),
                jsReader.findEventHandlers(),
                TLAppScanner::union)
                .flatMap(list -> compatibilitySupport(list, javaScanner::findEventHandlers));

        Single<List<ScanRecord>> proxyEventHandlers = proxyEventsReader.findProxyEventHandlers();

        Single<List<ScanRecord>> messageHandlers = Single.zip(
                javaReader.findMessageHandlers(),
                jsReader.findMessageHandlers(),
                TLAppScanner::union)
                .flatMap(list -> compatibilitySupport(list, javaScanner::findMessageHandlers));

        Single<List<ScanRecord>> conditionHandlers = Single.zip(
                javaReader.findConditionHandlers(),
                jsReader.findConditionHandlers(),
                TLAppScanner::union)
                .flatMap(list -> compatibilitySupport(list, javaScanner::findConditionHandlers));

        Single<List<ScanRecord>> transitionHandlers = Single.zip(
                javaReader.findTransitionHandlers(),
                jsReader.findTransitionHandlers(),
                TLAppScanner::union)
                .flatMap(list -> compatibilitySupport(list, javaScanner::findTransitionHandlers));

        return Single.zip(appModules, eventHandlers, proxyEventHandlers, messageHandlers,
                conditionHandlers, transitionHandlers,
                (modules, events, proxies, messages, conditions, transitions) -> new TLAppScannerResults()
                        .withAppModules(modules)
                        .withEventHandlers(events)
                        .withProxyHandlers(proxies)
                        .withMessageHandlers(messages)
                        .withConditionHandlers(conditions)
                        .withTransitionHandlers(transitions))
                .subscribeOn(Schedulers.io());
    }

    @SuppressWarnings("UnstableApiUsage")
    private Single<List<ScanRecord>> compatibilitySupport(List<ScanRecord> records,
                                                          Supplier<Single<List<ScanRecord>>> supplyIfEmtpy) {
        return Single.just(records)
                .filter(CollectionUtils::isNotEmpty)
                .switchIfEmpty(supplyIfEmtpy.get());
    }

    @SafeVarargs
    private static List<ScanRecord> union(List<ScanRecord>... lists) {
        Set<ScanRecord> combined = Sets.newHashSet();
        Arrays.stream(lists).forEach(combined::addAll);
        return Lists.newArrayList(combined);
    }
}
