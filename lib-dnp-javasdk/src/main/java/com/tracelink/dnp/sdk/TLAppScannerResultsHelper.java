package com.tracelink.dnp.sdk;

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
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLActivityMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLNotificationMessageHandlerRxV2;
import com.tracelink.dnp.api.module.DnpApplicationModule;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.appregister.HandlerStyle;
import com.tracelink.dnp.sdk.appregister.JavaClassScanRecord;
import com.tracelink.dnp.sdk.appregister.ConditionEventScanRecord;
import com.tracelink.dnp.sdk.appregister.EventScanRecord;
import com.tracelink.dnp.sdk.appregister.MessageScanRecord;
import com.tracelink.dnp.sdk.appregister.ModuleScanRecord;
import com.tracelink.dnp.sdk.appregister.TransitionEventScanRecord;
import com.tracelink.dnp.sdk.appregister.ModuleStyle;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.utils.functional.Try;

import java.lang.annotation.Annotation;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static java.util.Collections.emptyList;

public class TLAppScannerResultsHelper {

    // opus-module-def.json support
    private static final Map<Class<?>, ModuleStyle> MODULE_STYLE_MAP;
    private static final Map<Class<?>, HandlerStyle> HANDLER_STYLE_MAP;

    // Annotation Scanning support
    private static final String FILTER_APP_MODULES = "appModules";
    private static final String FILTER_EVENT_HANDLERS = "eventHandlers";
    private static final String FILTER_PROXY_HANDLERS = "proxyHandlers";
    private static final String FILTER_MESSAGE_HANDLERS = "messageHandlers";
    private static final String FILTER_ERROR_MESSAGE_HANDLERS = "errorMessageHandlers";
    private static final String FILTER_CONDITION_HANDLERS = "conditionHandlers";
    private static final String FILTER_TRANSITION_HANDLERS = "transitionHandlers";
    private static final Map<Class<?>, Map<String, List<Class<?>>>> SCAN_FILTER_MAP;

    static {
        // opus-module-def support
        MODULE_STYLE_MAP = Map.of(
                DnpApplicationVerticleDelegate.class, ModuleStyle.NON_RX,
                DnpApplicationVerticleDelegateRx.class, ModuleStyle.RX,
                DnpApplicationVerticleDelegateJs.class, ModuleStyle.JS
        );

        HANDLER_STYLE_MAP = Map.of(
                DnpApplicationVerticleDelegate.class, HandlerStyle.NON_RX,
                DnpApplicationVerticleDelegateRx.class, HandlerStyle.RX,
                DnpApplicationVerticleDelegateJs.class, HandlerStyle.JS
        );

        // Annotation Scanning support
        Map<String, List<Class<?>>> dnpMap = Map.of(
                FILTER_APP_MODULES, Collections.singletonList(DnpApplicationModule.class),
                FILTER_EVENT_HANDLERS, Collections.singletonList(DnpEventHandler.class),
                FILTER_MESSAGE_HANDLERS, Arrays.asList(TLDeciderMessageHandler.class,
                        TLActivityMessageHandler.class, TLNotificationMessageHandler.class)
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

        TLAppScannerResults subset = new TLAppScannerResults();
        if (masterResults.getModelDefinitionVersion() == 0) {
            // Annotation scanner results
            if (SCAN_FILTER_MAP.containsKey(delegateClass)) {
                Map<String, List<Class<?>>> filterMap = SCAN_FILTER_MAP.get(delegateClass);
                subset = getAnnotationSubset(masterResults,
                        filterMap.getOrDefault(FILTER_APP_MODULES, emptyList()),
                        filterMap.getOrDefault(FILTER_EVENT_HANDLERS, emptyList()),
                        filterMap.getOrDefault(FILTER_PROXY_HANDLERS, emptyList()),
                        filterMap.getOrDefault(FILTER_MESSAGE_HANDLERS, emptyList()),
                        filterMap.getOrDefault(FILTER_CONDITION_HANDLERS, emptyList()),
                        filterMap.getOrDefault(FILTER_TRANSITION_HANDLERS, emptyList()),
                        filterMap.getOrDefault(FILTER_ERROR_MESSAGE_HANDLERS, emptyList()));
            }
        } else {
            // opus-module-def results
            if (MODULE_STYLE_MAP.containsKey(delegateClass)) {
                ModuleStyle moduleStyle = MODULE_STYLE_MAP.get(delegateClass);
                HandlerStyle handlerStyle = HANDLER_STYLE_MAP.get(delegateClass);
                subset = getSubset(masterResults, moduleStyle, handlerStyle);
            }
        }

        return subset.withModelDefinitionVersion(masterResults.getModelDefinitionVersion());
    }

    private static TLAppScannerResults getSubset(TLAppScannerResults masterResults,
                                                 ModuleStyle moduleStyle,
                                                 HandlerStyle handlerStyle) {
        TLAppScannerResults results = new TLAppScannerResults()
                .withAppModules(filterAppModules(masterResults.getAppModules(), moduleStyle))
                .withEventHandlers(filterEventHandlers(masterResults.getEventHandlers(), handlerStyle))
                .withMessageHandlers(filterMessageHandlers(masterResults.getMessageHandlers(), handlerStyle))
                .withErrorMessageHandlers(filterErrorMessageHandlers(masterResults.getErrorMessageHandlers(),
                        handlerStyle))
                .withConditionHandlers(filterConditionHandlers(masterResults.getConditionHandlers(), handlerStyle))
                .withTransitionHandlers(filterTransitionHandlers(masterResults.getTransitionHandlers(), handlerStyle));

        if (handlerStyle == HandlerStyle.RX) {
            results.withProxyHandlers(masterResults.getProxyHandlers());
        }

        return results;
    }

    private static List<ScanRecord> filterAppModules(List<ScanRecord> records, ModuleStyle style) {
        return records.stream()
                .filter(rec -> filterAppModule(rec, style))
                .collect(Collectors.toList());
    }

    private static Boolean filterAppModule(ScanRecord record, ModuleStyle style) {
        return Try.ofNullable(record)
                .mapTry(ModuleScanRecord.class::cast)
                .map(ModuleScanRecord::getModuleAnnotation)
                .filter(Objects::nonNull)
                .map(info -> info.getModuleStyle() == style)
                .orElse(false);
    }

    private static List<ScanRecord> filterEventHandlers(List<ScanRecord> records, HandlerStyle style) {
        return records.stream()
                .filter(rec -> filterEventHandler(rec, style))
                .collect(Collectors.toList());
    }

    private static Boolean filterEventHandler(ScanRecord record, HandlerStyle style) {
        return Try.ofNullable(record)
                .mapTry(EventScanRecord.class::cast)
                .map(EventScanRecord::getHandlerInfo)
                .filter(Objects::nonNull)
                .map(info -> info.getHandlerStyle() == style)
                .orElse(false);
    }

    private static List<ScanRecord> filterMessageHandlers(List<ScanRecord> records, HandlerStyle style) {
        return records.stream()
                .filter(rec -> filterMessageHandler(rec, style))
                .collect(Collectors.toList());
    }

    private static Boolean filterMessageHandler(ScanRecord record, HandlerStyle style) {
        return Try.ofNullable(record)
                .mapTry(MessageScanRecord.class::cast)
                .map(MessageScanRecord::getHandlerInfo)
                .filter(Objects::nonNull)
                .map(info -> info.getHandlerStyle() == style)
                .orElse(false);
    }

    private static List<ScanRecord> filterErrorMessageHandlers(List<ScanRecord> records, HandlerStyle style) {
        return records.stream()
                .filter(rec -> filterErrorMessageHandler(rec, style))
                .collect(Collectors.toList());
    }

    private static Boolean filterErrorMessageHandler(ScanRecord record, HandlerStyle style) {
        return Try.ofNullable(record)
                .mapTry(MessageScanRecord.class::cast)
                .map(MessageScanRecord::getHandlerInfo)
                .filter(Objects::nonNull)
                .map(info -> info.getHandlerStyle() == style)
                .orElse(false);
    }

    private static List<ScanRecord> filterConditionHandlers(List<ScanRecord> records, HandlerStyle style) {
        return records.stream()
                .filter(rec -> filterConditionHandler(rec, style))
                .collect(Collectors.toList());
    }

    private static Boolean filterConditionHandler(ScanRecord record, HandlerStyle style) {
        return Try.ofNullable(record)
                .mapTry(ConditionEventScanRecord.class::cast)
                .map(ConditionEventScanRecord::getHandlerInfo)
                .filter(Objects::nonNull)
                .map(info -> info.getHandlerStyle() == style)
                .orElse(false);
    }

    private static List<ScanRecord> filterTransitionHandlers(List<ScanRecord> records, HandlerStyle style) {
        return records.stream()
                .filter(rec -> filterTransitionHandler(rec, style))
                .collect(Collectors.toList());
    }

    private static Boolean filterTransitionHandler(ScanRecord record, HandlerStyle style) {
        return Try.ofNullable(record)
                .mapTry(TransitionEventScanRecord.class::cast)
                .map(TransitionEventScanRecord::getHandlerInfo)
                .filter(Objects::nonNull)
                .map(info -> info.getHandlerStyle() == style)
                .orElse(false);
    }

    private static TLAppScannerResults getAnnotationSubset(TLAppScannerResults masterResults,
                                                           List<Class<?>> appModuleClasses,
                                                           List<Class<?>> eventHandlerClasses,
                                                           List<Class<?>> proxyHandlerClasses,
                                                           List<Class<?>> messageHandlerClasses,
                                                           List<Class<?>> conditionClasses,
                                                           List<Class<?>> transitionClasses,
                                                           List<Class<?>> errorMessageHandlers) {

        return new TLAppScannerResults()
                .withAppModules(filterRecordsAssignable(masterResults.getAppModules(), appModuleClasses))
                .withEventHandlers(filterRecordsAssignable(masterResults.getEventHandlers(), eventHandlerClasses))
                .withProxyHandlers(proxyHandlerClasses.size() > 0 ? masterResults.getProxyHandlers() : emptyList())
                .withMessageHandlers(filterRecordsAssignable(masterResults.getMessageHandlers(), messageHandlerClasses))
                .withErrorMessageHandlers(filterRecordsAssignable(masterResults.getErrorMessageHandlers(),
                        errorMessageHandlers))
                .withConditionHandlers(filterRecordsAnnotated(masterResults.getConditionHandlers(), conditionClasses))
                .withTransitionHandlers(filterRecordsAnnotated(masterResults.getTransitionHandlers(),
                        transitionClasses));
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
}
