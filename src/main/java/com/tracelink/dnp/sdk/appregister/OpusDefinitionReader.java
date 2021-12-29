package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.models.ProxyEvent;
import com.tracelink.dnp.sdk.models.js.ConditionEventHandlerInfo;
import com.tracelink.dnp.sdk.models.js.EventHandler;
import com.tracelink.dnp.sdk.models.js.HandlerInfo;
import com.tracelink.dnp.sdk.models.js.HandlersInformation;
import com.tracelink.dnp.sdk.models.js.MessageHandler;
import com.tracelink.dnp.sdk.models.js.ModuleInformation;
import com.tracelink.dnp.sdk.models.js.OpusModuleDefinition;
import com.tracelink.dnp.sdk.models.js.TransitionEventHandlerInfo;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;

import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

abstract class OpusDefinitionReader implements DnpScanner {

    protected final ContextLogger logger;
    protected final OpusModuleDefinition moduleDefinition;
    private final HandlerStyle defaultHandlerStyle;

    OpusDefinitionReader(OpusModuleDefinition moduleDefinition,
                         ContextLogger logger,
                         ModuleStyle defaultModuleStyle,
                         HandlerStyle defaultHandlerStyle) {
        this.moduleDefinition = moduleDefinition;
        this.logger = logger;
        this.defaultHandlerStyle = defaultHandlerStyle;

        Optional.ofNullable(moduleDefinition.getModuleInformation()).ifPresent(info -> {
            if (info.getModuleStyle() == null) {
                info.setModuleStyle(defaultModuleStyle);
            }
        });
    }

    @Override
    public int getModelDefinitionVersion() {
        return moduleDefinition.getModelDefinitionVersion();
    }

    @Override
    public Single<List<ScanRecord>> findApplicationModules() {
        return Try.ofNullable(moduleDefinition)
                .mapNullable(OpusModuleDefinition::getModuleInformation)
                .map(this::createScanRecord)
                .filter(Objects::nonNull)
                .map(Collections::singletonList)
                .recover(ex -> Collections.emptyList())
                .toSingle();
    }

    @Override
    public Single<List<ScanRecord>> findEventHandlers() {
        return Try.ofNullable(moduleDefinition)
                .mapNullable(OpusModuleDefinition::getHandlersInformation)
                .mapNullable(HandlersInformation::getEventHandlers)
                .filter(CollectionUtils::isNotEmpty)
                .map(infos -> infos.stream()
                        .map(this::withHandlerStyleIfMissing)
                        .distinct()
                        .map(this::createScanRecord)
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList()))
                .recover(ex -> Collections.emptyList())
                .toSingle();
    }

    @Override
    public Single<List<ScanRecord>> findProxyHandlers() {
        return Try.ofNullable(moduleDefinition)
                .mapNullable(OpusModuleDefinition::getHandlersInformation)
                .mapNullable(HandlersInformation::getProxyHandlers)
                .filter(CollectionUtils::isNotEmpty)
                .map(infos -> infos.stream()
                        .distinct()
                        .map(this::createScanRecord)
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList()))
                .recover(ex -> Collections.emptyList())
                .toSingle();
    }

    @Override
    public Single<List<ScanRecord>> findMessageHandlers() {
        return Try.ofNullable(moduleDefinition)
                .mapNullable(OpusModuleDefinition::getHandlersInformation)
                .mapNullable(HandlersInformation::getMessageHandlers)
                .filter(CollectionUtils::isNotEmpty)
                .map(infos -> infos.stream()
                        .map(this::withHandlerStyleIfMissing)
                        .distinct()
                        .map(this::createScanRecord)
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList()))
                .recover(ex -> Collections.emptyList())
                .toSingle();
    }

    @Override
    public Single<List<ScanRecord>> findConditionHandlers() {
        return Try.ofNullable(moduleDefinition)
                .mapNullable(OpusModuleDefinition::getHandlersInformation)
                .mapNullable(HandlersInformation::getConditionEventHandlers)
                .filter(CollectionUtils::isNotEmpty)
                .map(infos -> infos.stream()
                        .map(this::withHandlerStyleIfMissing)
                        .distinct()
                        .map(this::createScanRecord)
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList()))
                .recover(ex -> Collections.emptyList())
                .toSingle();
    }

    @Override
    public Single<List<ScanRecord>> findTransitionHandlers() {
        return Try.ofNullable(moduleDefinition)
                .mapNullable(OpusModuleDefinition::getHandlersInformation)
                .mapNullable(HandlersInformation::getTransitionEventHandlers)
                .filter(CollectionUtils::isNotEmpty)
                .map(infos -> infos.stream()
                        .map(this::withHandlerStyleIfMissing)
                        .distinct()
                        .map(this::createScanRecord)
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList()))
                .recover(ex -> Collections.emptyList())
                .toSingle();
    }

    protected ScanRecord createScanRecord(ModuleInformation moduleInformation) {
        return new JsModuleScanRecord(moduleInformation);
    }

    protected ScanRecord createScanRecord(EventHandler eventHandler) {
        return new JsEventScanRecord(eventHandler);
    }

    protected ScanRecord createScanRecord(MessageHandler messageHandler) {
        return new JsMessageScanRecord(messageHandler);
    }

    protected ScanRecord createScanRecord(ConditionEventHandlerInfo conditionEventHandler) {
        return new JsConditionEventScanRecord(conditionEventHandler);
    }

    protected ScanRecord createScanRecord(TransitionEventHandlerInfo transitionEventHandler) {
        return new JsTransitionEventScanRecord(transitionEventHandler);
    }

    protected ScanRecord createScanRecord(ProxyEvent proxyEvent) {
        return new ProxyEventScanRecord(proxyEvent);
    }

    private <T extends HandlerInfo<T>> T withHandlerStyleIfMissing(T info) {
        return info.withHandlerStyleIfMissing(defaultHandlerStyle);
    }
}
