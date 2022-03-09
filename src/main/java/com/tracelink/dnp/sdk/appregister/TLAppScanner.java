package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;

import java.util.List;

public class TLAppScanner {

    private final DnpScanner dnpScanner;

    /**
     * Construct a new TLAppScanner.
     *
     * @param moduleContext       - Module context
     * @param logger              - Context logger
     * @param annotationProcessor - Annotation rocessor
     * @param basePackageName     - Base package name
     */
    public TLAppScanner(ModuleContext moduleContext,
                        ContextLogger logger,
                        AnnotationProcessor annotationProcessor,
                        String basePackageName) {

        if (moduleContext.getModuleType() == ModuleType.JAVASCRIPT) {
            dnpScanner = new JsDefinitionReader(moduleContext, logger);
        } else {
            dnpScanner = new JavaDefinitionReader(moduleContext, logger, annotationProcessor, basePackageName);
        }
    }

    /**
     * Perform a scan.
     *
     * @return Scan results
     */
    public Single<TLAppScannerResults> performScan() {
        Single<List<ScanRecord>> appModules = dnpScanner.findApplicationModules();
        Single<List<ScanRecord>> eventHandlers = dnpScanner.findEventHandlers();
        Single<List<ScanRecord>> proxyHandlers = dnpScanner.findProxyHandlers();
        Single<List<ScanRecord>> messageHandlers = dnpScanner.findMessageHandlers();
        Single<List<ScanRecord>> conditionHandlers = dnpScanner.findConditionHandlers();
        Single<List<ScanRecord>> transitionHandlers = dnpScanner.findTransitionHandlers();
        Single<List<ScanRecord>> errorMessageHandlers = dnpScanner.findErrorMessageHandlers();

        return Single.zip(appModules, eventHandlers, proxyHandlers, messageHandlers,
                conditionHandlers, transitionHandlers, errorMessageHandlers,
                (modules, events, proxies, messages, conditions, transitions, errorMessages)
                        -> {
                    System.out.println("Found " + errorMessages.size() + " error message handlers");
            return new TLAppScannerResults()
                            .withModelDefinitionVersion(dnpScanner.getModelDefinitionVersion())
                            .withAppModules(modules)
                            .withEventHandlers(events)
                            .withProxyHandlers(proxies)
                            .withMessageHandlers(messages)
                            .withConditionHandlers(conditions)
                            .withTransitionHandlers(transitions)
                            .withErrorMessageHandlers(errorMessages);
                })
                .subscribeOn(Schedulers.io());
    }
}
