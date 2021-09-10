package com.tracelink.dnp.sdk.appregister;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.ProxyEvent;
import com.tracelink.dnp.sdk.models.js.ConditionEventHandlerInfo;
import com.tracelink.dnp.sdk.models.js.EventHandler;
import com.tracelink.dnp.sdk.models.js.MessageHandler;
import com.tracelink.dnp.sdk.models.js.ModuleInformation;
import com.tracelink.dnp.sdk.models.js.OpusModuleDefinition;
import com.tracelink.dnp.sdk.models.js.TransitionEventHandlerInfo;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.Yaml;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.io.IOUtils;

import java.io.File;
import java.io.FileNotFoundException;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.OPUS_MODULE_DEF_YML;

class JsDefinitionReader extends OpusDefinitionReader {

    private static final String FILENAME = "proxy-events.yml";
    private final String deployedAt;

    /**
     * Construct JsDefinitionReader.
     *
     * @param moduleContext - Module context
     * @param logger        - Context logger
     */
    JsDefinitionReader(ModuleContext moduleContext, ContextLogger logger) {
        super(loadModuleDefinition(moduleContext, logger), logger);
        this.deployedAt = moduleContext.getDeployedAt();
    }

    @Override
    public Single<List<ScanRecord>> findProxyHandlers() {
        return super.findProxyHandlers()
                .filter(CollectionUtils::isNotEmpty)
                .switchIfEmpty(Single.defer(this::findProxyEventHandlersFromFile));
    }

    private static OpusModuleDefinition loadModuleDefinition(ModuleContext moduleContext, ContextLogger logger) {
        return loadModuleDefinition(moduleContext.getDeployedAt(), logger)
                .orElse(new OpusModuleDefinition().withModuleInformation(null));
    }

    private static Try<OpusModuleDefinition> loadModuleDefinition(String deployedAt, ContextLogger logger) {
        return JsUtils.loadModuleDefinition(deployedAt)
                .onSuccess(def -> logger.trace("JavaScript module definition: {}", Json.encode(def).orElse("")))
                .onFailure(ex -> {
                    if (!(ex instanceof FileNotFoundException)) {
                        logger.error("Failed to read application definition file " + OPUS_MODULE_DEF_YML, ex);
                    }
                });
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

    private Single<List<ScanRecord>> findProxyEventHandlersFromFile() {
        return loadYamlFromFile()
                .flatMap(yaml -> Yaml.decodeValue(yaml, new ProxyListTypeReference())
                        .onFailure(ex -> logger.error("Failed to decode " + FILENAME, ex)))
                .map(events -> events.stream()
                        .map(ProxyEventScanRecord::new)
                        .map(ScanRecord.class::cast)
                        .collect(Collectors.toList()))
                .toSingle()
                .onErrorResumeNext(ex -> Single.just(Lists.newArrayList()));
    }

    private Try<String> loadYamlFromFile() {
        return Try.success(Path.of(deployedAt, FILENAME))
                .map(Path::toFile)
                .filter(File::exists)
                .map(File::toURI)
                .mapTry(uri -> IOUtils.toString(uri, Charset.defaultCharset()));
    }

    private static class ProxyListTypeReference extends TypeReference<List<ProxyEvent>> {
    }
}
