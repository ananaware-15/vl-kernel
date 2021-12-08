package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.ApplicationModule;
import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.TLEventHandlerReactive;
import com.tracelink.dnp.api.annotation.TLConditionHandler;
import com.tracelink.dnp.api.annotation.TLTransitionEventHandler;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLNotificationMessageHandler;
import com.tracelink.dnp.api.handlers.messages.rx.TLActivityMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLNotificationMessageHandlerRx;
import com.tracelink.dnp.api.messages.v2.handlers.TLActivityMessageHandlerV2;
import com.tracelink.dnp.api.messages.v2.handlers.TLDeciderMessageHandlerV2;
import com.tracelink.dnp.api.messages.v2.handlers.TLErrorMessageHandlerV2;
import com.tracelink.dnp.api.messages.v2.handlers.TLNotificationMessageHandlerV2;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLActivityMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLNotificationMessageHandlerRxV2;
import com.tracelink.dnp.api.module.DnpApplicationModule;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.appregister.JavaClassScanRecord;
import com.tracelink.dnp.sdk.appregister.JsScanRecord;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;

import java.lang.annotation.Annotation;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static java.util.Collections.emptyList;

public class TLAppScannerResultsHelper {

    private static final String FILTER_APP_MODULES = "appModules";
    private static final String FILTER_EVENT_HANDLERS = "eventHandlers";
    private static final String FILTER_PROXY_HANDLERS = "proxyHandlers";
    private static final String FILTER_MESSAGE_HANDLERS = "messageHandlers";
    private static final String FILTER_CONDITION_HANDLERS = "conditionHandlers";
    private static final String FILTER_TRANSITION_HANDLERS = "transitionHandlers";
    private static final Map<Class<?>, Map<String, List<Class<?>>>> SCAN_FILTER_MAP;

    static {
        Map<String, List<Class<?>>> legacyMap = Map.of(
                FILTER_APP_MODULES, Collections.singletonList(ApplicationModule.class),
                FILTER_EVENT_HANDLERS, Arrays.asList(TLEventHandlerReactive.class, TLEventHandler.class)
        );

        Map<String, List<Class<?>>> dnpMap = Map.of(
                FILTER_APP_MODULES, Collections.singletonList(DnpApplicationModule.class),
                FILTER_EVENT_HANDLERS, Collections.singletonList(DnpEventHandler.class),
                FILTER_MESSAGE_HANDLERS, Arrays.asList(TLDeciderMessageHandler.class,
                        TLActivityMessageHandler.class, TLNotificationMessageHandler.class,
                        TLDeciderMessageHandlerV2.class, TLActivityMessageHandlerV2.class,
                        TLNotificationMessageHandlerV2.class)
        );

        Map<String, List<Class<?>>> dnpRxMap = Map.of(
                FILTER_APP_MODULES, Collections.singletonList(DnpApplicationModuleRx.class),
                FILTER_EVENT_HANDLERS, Collections.singletonList(DnpEventHandlerRx.class),
                FILTER_PROXY_HANDLERS, Collections.singletonList(Class.class),
                FILTER_MESSAGE_HANDLERS, Arrays.asList(TLDeciderMessageHandlerRx.class,
                        TLActivityMessageHandlerRx.class, TLNotificationMessageHandlerRx.class,
                        TLDeciderMessageHandlerRxV2.class, TLActivityMessageHandlerRxV2.class,
                        TLNotificationMessageHandlerRxV2.class),
                FILTER_CONDITION_HANDLERS, Collections.singletonList(TLConditionHandler.class),
                FILTER_TRANSITION_HANDLERS, Collections.singletonList(TLTransitionEventHandler.class)
        );

        SCAN_FILTER_MAP = Map.of(
                LegacyApplicationVerticleDelegate.class, legacyMap,
                DnpApplicationVerticleDelegate.class, dnpMap,
                DnpApplicationVerticleDelegateRx.class, dnpRxMap
        );
    }

    /**
     * Get a subset of the TLAppScannerResults based on the target app verticle delegate class.
     *
     * @param masterResults - Master scan results
     * @param delegateClass - App verticle delegate who will own the subset
     * @return New TLAppScannerResults, a subset of the original
     */
    public static TLAppScannerResults getSubset(TLAppScannerResults masterResults,
                                                Class<? extends TLApplicationVerticle.InternalDelegate> delegateClass) {

        TLAppScannerResults subset;
        if (DnpApplicationVerticleDelegateJs.class.equals(delegateClass)) {
            subset = getJsSubset(masterResults);
        } else if (SCAN_FILTER_MAP.containsKey(delegateClass)) {
            Map<String, List<Class<?>>> filterMap = SCAN_FILTER_MAP.get(delegateClass);
            subset = getJavaSubset(masterResults,
                    filterMap.getOrDefault(FILTER_APP_MODULES, emptyList()),
                    filterMap.getOrDefault(FILTER_EVENT_HANDLERS, emptyList()),
                    filterMap.getOrDefault(FILTER_PROXY_HANDLERS, emptyList()),
                    filterMap.getOrDefault(FILTER_MESSAGE_HANDLERS, emptyList()),
                    filterMap.getOrDefault(FILTER_CONDITION_HANDLERS, emptyList()),
                    filterMap.getOrDefault(FILTER_TRANSITION_HANDLERS, emptyList()));
        } else {
            throw new IllegalArgumentException("Unknown App Verticle Delegate " + delegateClass.getSimpleName());
        }

        return subset;
    }

    /**
     * Get a subset of the TLAppScannerResults based on input Java classes.
     *
     * @param masterResults         - Master scan results
     * @param appModuleClasses      - List of supported Application Module classes
     * @param eventHandlerClasses   - List of support Event Handler classes
     * @param messageHandlerClasses - List of support Message Handler classes
     * @param conditionClasses      - List of supported Condition Handler classes
     * @param transitionClasses     - List of supported Transition Handler classes
     * @return New TLAppScannerResults, a subset of the original
     */
    private static TLAppScannerResults getJavaSubset(TLAppScannerResults masterResults,
                                                     List<Class<?>> appModuleClasses,
                                                     List<Class<?>> eventHandlerClasses,
                                                     List<Class<?>> proxyHandlerClasses,
                                                     List<Class<?>> messageHandlerClasses,
                                                     List<Class<?>> conditionClasses,
                                                     List<Class<?>> transitionClasses) {

        return new TLAppScannerResults()
                .withAppModules(filterRecordsAssignable(masterResults.getAppModules(), appModuleClasses))
                .withEventHandlers(filterRecordsAssignable(masterResults.getEventHandlers(), eventHandlerClasses))
                .withProxyHandlers(proxyHandlerClasses.size() > 0 ? masterResults.getProxyHandlers() : emptyList())
                .withMessageHandlers(filterRecordsAssignable(masterResults.getMessageHandlers(), messageHandlerClasses))
                .withConditionHandlers(filterRecordsAnnotated(masterResults.getConditionHandlers(), conditionClasses))
                .withTransitionHandlers(filterRecordsAnnotated(masterResults.getTransitionHandlers(),
                        transitionClasses));
    }

    /**
     * Get a subset of the TLAppScannerResults that are JavaScript results.
     *
     * @param masterResults - Master scan results
     * @return New TLAppScannerResults, a subset of the original
     */
    private static TLAppScannerResults getJsSubset(TLAppScannerResults masterResults) {
        return new TLAppScannerResults()
                .withAppModules(filterJsRecords(masterResults.getAppModules()))
                .withEventHandlers(filterJsRecords(masterResults.getEventHandlers()))
                .withProxyHandlers(emptyList())
                .withMessageHandlers(filterJsRecords(masterResults.getMessageHandlers()))
                .withConditionHandlers(filterJsRecords(masterResults.getConditionHandlers()))
                .withTransitionHandlers(filterJsRecords(masterResults.getTransitionHandlers()));
    }

    private static List<ScanRecord> filterRecordsAssignable(List<ScanRecord> masterList, List<Class<?>> filter) {
        return masterList.stream()
                .filter(record -> record instanceof JavaClassScanRecord)
                .map(JavaClassScanRecord.class::cast)
                .filter(record -> isAssignable(record, filter))
                .collect(Collectors.toList());
    }

    private static List<ScanRecord> filterRecordsAnnotated(List<ScanRecord> masterList, List<Class<?>> filter) {
        return masterList.stream()
                .filter(record -> record instanceof JavaClassScanRecord)
                .map(JavaClassScanRecord.class::cast)
                .filter(record -> isAnnotated(record, filter))
                .collect(Collectors.toList());
    }

    private static boolean isAssignable(JavaClassScanRecord record, List<Class<?>> filter) {
        return filter.stream().anyMatch(clazz -> clazz.isAssignableFrom(record.getAnnotatedClass()));
    }

    @SuppressWarnings("unchecked")
    private static boolean isAnnotated(JavaClassScanRecord record, List<Class<?>> filter) {
        return filter.stream()
                .filter(Class::isAnnotation)
                .map(clazz -> (Class<? extends Annotation>) clazz)
                .anyMatch(clazz -> record.getAnnotatedClass().isAnnotationPresent(clazz));
    }

    private static List<ScanRecord> filterJsRecords(List<ScanRecord> masterList) {
        return masterList.stream()
                .filter(record -> record instanceof JsScanRecord)
                .collect(Collectors.toList());
    }
}
