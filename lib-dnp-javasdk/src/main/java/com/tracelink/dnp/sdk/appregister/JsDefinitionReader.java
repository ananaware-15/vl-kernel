package com.tracelink.dnp.sdk.appregister;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.ProxyEvent;
import com.tracelink.dnp.sdk.models.moduledef.OpusModuleDefinition;
import com.tracelink.dnp.sdk.utils.OpusModuleDefinitionUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.Yaml;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.io.IOUtils;

import java.io.File;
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
        super(loadModuleDefinition(moduleContext, logger), logger, ModuleStyle.JS, HandlerStyle.JS);
        this.deployedAt = moduleContext.getDeployedAt();
        this.moduleDefinition.setModelDefinitionVersion(OpusModuleDefinition.DEFAULT_VERSION);
    }

    @Override
    public Single<List<ScanRecord>> findProxyHandlers() {
        return super.findProxyHandlers()
                .filter(CollectionUtils::isNotEmpty)
                .switchIfEmpty(Single.defer(this::findProxyEventHandlersFromFile));
    }

    private static OpusModuleDefinition loadModuleDefinition(ModuleContext moduleContext, ContextLogger logger) {
        return loadModuleDefinition(moduleContext.getDeployedAt(), logger)
                .orElseThrow(IllegalStateException::new);
    }

    private static Try<OpusModuleDefinition> loadModuleDefinition(String deployedAt, ContextLogger logger) {
        return loadModuleDefinition(deployedAt)
                .onSuccess(def -> logger.trace("JavaScript module definition: {}", Json.encode(def).orElse("")))
                .onFailure(ex -> logger.error("Failed to read application definition file " + OPUS_MODULE_DEF_YML, ex));
    }

    private static Try<OpusModuleDefinition> loadModuleDefinition(String deployedAt) {
        return OpusModuleDefinitionUtils.loadModuleDefinition(deployedAt,
                OPUS_MODULE_DEF_YML,
                Yaml.IMPL::decodeValueRelaxed);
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
