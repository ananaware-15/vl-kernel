package com.tracelink.dnp.sdk;

import com.tracelink.dnp.sdk.appregister.HandlerStyle;
import com.tracelink.dnp.sdk.appregister.JsConditionEventScanRecord;
import com.tracelink.dnp.sdk.appregister.JsEventScanRecord;
import com.tracelink.dnp.sdk.appregister.JsMessageScanRecord;
import com.tracelink.dnp.sdk.appregister.JsModuleScanRecord;
import com.tracelink.dnp.sdk.appregister.JsTransitionEventScanRecord;
import com.tracelink.dnp.sdk.appregister.ModuleStyle;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.utils.functional.Try;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

public class TLAppScannerResultsHelper {

    private static final Map<Class<?>, ModuleStyle> MODULE_STYLE_MAP;
    private static final Map<Class<?>, HandlerStyle> HANDLER_STYLE_MAP;

    static {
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
        if (MODULE_STYLE_MAP.containsKey(delegateClass)) {
            ModuleStyle moduleStyle = MODULE_STYLE_MAP.get(delegateClass);
            HandlerStyle handlerStyle = HANDLER_STYLE_MAP.get(delegateClass);
            subset = getSubset(masterResults, moduleStyle, handlerStyle);
        } else {
            subset = new TLAppScannerResults();
        }

        return subset;
    }

    private static TLAppScannerResults getSubset(TLAppScannerResults masterResults,
                                                 ModuleStyle moduleStyle,
                                                 HandlerStyle handlerStyle) {
        TLAppScannerResults results = new TLAppScannerResults()
                .withAppModules(filterAppModules(masterResults.getAppModules(), moduleStyle))
                .withEventHandlers(filterEventHandlers(masterResults.getEventHandlers(), handlerStyle))
                .withMessageHandlers(filterMessageHandlers(masterResults.getMessageHandlers(), handlerStyle))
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
                .mapTry(JsModuleScanRecord.class::cast)
                .map(JsModuleScanRecord::getModuleAnnotation)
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
                .mapTry(JsEventScanRecord.class::cast)
                .map(JsEventScanRecord::getHandlerInfo)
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
                .mapTry(JsMessageScanRecord.class::cast)
                .map(JsMessageScanRecord::getHandlerInfo)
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
                .mapTry(JsConditionEventScanRecord.class::cast)
                .map(JsConditionEventScanRecord::getHandlerInfo)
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
                .mapTry(JsTransitionEventScanRecord.class::cast)
                .map(JsTransitionEventScanRecord::getHandlerInfo)
                .filter(Objects::nonNull)
                .map(info -> info.getHandlerStyle() == style)
                .orElse(false);
    }
}
