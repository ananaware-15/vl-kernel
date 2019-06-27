package com.tracelink.tde.sdk.context;

import com.google.common.base.Strings;
import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.tde.sdk.cache.TLCache;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class SchemasRepo implements TLCache{

    LoadingCache<String, Set<String>> schemasCache;
    protected final Logger logger = LoggerFactory.getLogger(SchemasRepo.class);

    private SchemasRepo() {
        schemasCache = getNoexpireLoadingCache(this::getSchemasFromResource);
    }

    private static class SchemasRepoHolder {
        public static final SchemasRepo instance = new SchemasRepo();
    }

    public static SchemasRepo getInstance() {

        return SchemasRepoHolder.instance;
    }

    public Set<String> getSchemasFromResource(String appName) {

        return Try.ofNullable(getClass().getClassLoader().getResource("schemas"))
                .mapTry(resourceURL -> resourceURL.toURI())
                .map(uri -> Paths.get(uri))
                .mapTry(path -> Files.walk(path))
                .map(pathStream -> pathStream.filter(path -> path.toFile().isFile()))
                .map(this::getStringFromFileStream)
                .getOrElseGet(error -> {
                    String errMsg = String.format("fail to get a set of schemas for %s", appName);
                    logger.error(errMsg, error);
                    return Collections.EMPTY_SET;
                });
    }

    public Set<String> getStringFromFileStream(Stream<Path> pathStream) {
        return pathStream.map(this::getStringFromFile)
                .filter(s -> !Strings.isNullOrEmpty(s))
                .collect(Collectors.toSet());
    }

    public String getStringFromFile(Path path) {

        return Try.of(() -> new String(Files.readAllBytes(path)))
                .getOrElseGet(error -> {
                    String errMsg = String.format("fail to read content as string from the schema %s", path);
                    logger.error(errMsg, error);
                    return "";
        });
    }
}
