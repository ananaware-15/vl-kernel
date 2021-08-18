package com.tracelink.dnp.sdk.appregister;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.ProxyEvent;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Yaml;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;

import java.io.File;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.function.Consumer;
import java.util.stream.Collectors;

public class ProxyEventsReader {

    private static final String FILENAME = "proxy-events.yml";
    private final Vertx vertx;
    private final String deploymentLocation;
    private final ClassLoader classLoader;
    private final ContextLogger logger;

    ProxyEventsReader(Vertx vertx,
                      ModuleContext moduleContext,
                      AnnotationProcessor annotationProcessor,
                      ContextLogger logger) {
        this(vertx, moduleContext.getDeployedAt(), annotationProcessor.getClassLoader(), logger);
    }

    ProxyEventsReader(Vertx vertx, String deploymentLocation, ClassLoader classLoader, ContextLogger logger) {
        this.vertx = vertx;
        this.deploymentLocation = deploymentLocation;
        this.classLoader = classLoader;
        this.logger = logger;
    }

    /**
     * Find all of the proxy event handlers.
     *
     * @return Proxy event scan records
     */
    public Single<List<ScanRecord>> findProxyEventHandlers() {
        return vertx.<List<ScanRecord>>rxExecuteBlocking(promise ->
                loadYamlFromFile()
                        .recoverWith(ex -> loadYamlFromResource())
                        .recoverWith(ex -> Try.failure(new NoSuchElementException(FILENAME + " not found")))
                        .flatMap(yaml -> Yaml.decodeValue(yaml, new ProxyListTypeReference())
                                .onFailure(ex -> logger.error("Failed to decode " + FILENAME, ex)))
                        .map(events -> events.stream()
                                .map(ProxyEventScanRecord::new)
                                .map(ScanRecord.class::cast)
                                .collect(Collectors.toList()))
                        .onSuccess((Consumer<List<ScanRecord>>) promise::complete)
                        .onFailure(promise::fail))
                .flatMapSingle(records -> Single.fromCallable(() -> records))
                .onErrorResumeNext(ex -> Single.just(Lists.newArrayList()));
    }

    private Try<String> loadYamlFromResource() {
        return Try.ofNullable(classLoader.getResourceAsStream(FILENAME))
                .mapTry(stream -> IOUtils.toString(stream, Charset.defaultCharset()));
    }

    private Try<String> loadYamlFromFile() {
        return Try.success(Path.of(deploymentLocation, FILENAME))
                .map(Path::toFile)
                .filter(File::exists)
                .map(File::toURI)
                .mapTry(uri -> IOUtils.toString(uri, Charset.defaultCharset()));
    }

    private static class ProxyListTypeReference extends TypeReference<List<ProxyEvent>> {
    }
}
