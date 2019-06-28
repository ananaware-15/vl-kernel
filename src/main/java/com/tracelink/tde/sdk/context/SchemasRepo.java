package com.tracelink.tde.sdk.context;

import com.google.common.base.Strings;
import com.google.common.cache.Cache;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.tde.sdk.cache.TLCache;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class SchemasRepo implements TLCache{

    protected final Logger logger = LoggerFactory.getLogger(SchemasRepo.class);
    private static Cache<String, Set<String>> schemasCache;

    private SchemasRepo() {
        schemasCache = getNoExpireCache();
    }

    private static class SchemasRepoHolder {
        public static final SchemasRepo INSTANCE = new SchemasRepo();
    }

    public static SchemasRepo getInstance() {
        return SchemasRepoHolder.INSTANCE;
    }

    public Try<Set<String>> getSchemasFromResource() {
        return Try.ofNullable(getClass().getClassLoader().getResource("schemas"))
                .mapTry(resourceURL -> resourceURL.toURI())
                .map(uri -> Paths.get(uri))
                .flatMap(this::getSchemasFromDirPath);
    }

    public Try<Set<String>> getSchemasFromDirPath(Path dirPath) {
        return Try.ofNullable(dirPath)
                .mapTry(path -> Files.walk(path))
                .map(pathStream -> pathStream.filter(path -> path.toFile().isFile()))
                .map(this::readContentAsFromFileStream);
    }

    public Set<String> readContentAsFromFileStream(Stream<Path> pathStream) {
        return pathStream.map(this::readContentAsStringFromPath)
                .filter(s -> !Strings.isNullOrEmpty(s))
                .collect(Collectors.toSet());
    }

    public String readContentAsStringFromPath(Path path) {
        return Try.of(() -> new String(Files.readAllBytes(path)))
                .getOrElseGet(error -> {
                    String errMsg = String.format("fail to read content as string from the schema %s", path);
                    logger.error(errMsg, error);
                    return "";
        });
    }

    public Set<String> getSchemasForApp(String appName) {
        return Try.ofNullable(schemasCache.getIfPresent(appName))
                .getOrElseGet(error -> {
                    String msg = String.format("no schema found for %s", appName);
                    logger.debug(msg, error);
                    return new HashSet<>();
                });

    }

    public Try<Void> appendSchemasForApp(String appName, Set<String> newSchemas) {
        return Try.run(() -> {
            Set<String> allSchemas = getSchemasForApp(appName);
            allSchemas.addAll(newSchemas);
            schemasCache.put(appName, allSchemas);
        });
    }

    public Try<Void> appendSchemasForAppFromDirPath(String appName, Path dirPath) {
        return getSchemasFromDirPath(dirPath)
                .flatMap(schemas -> appendSchemasForApp(appName, schemas));
    }


    public Try<Void> putSchemasForApp(String appName, Set<String> schemas) {
        return Try.run(() -> {
            schemasCache.put(appName, schemas);
        });
    }

    public Try<Void> putSchemasForAppFromDirPath(String appName, Path dirPath) {
        return getSchemasFromDirPath(dirPath)
                .flatMap(schemas -> putSchemasForApp(appName, schemas));
    }

    public long getSchemasCount() {
        return schemasCache.size();
    }
}
