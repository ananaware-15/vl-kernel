package com.tracelink.dnp.sdk.context;

import com.google.common.base.Strings;
import com.google.common.cache.Cache;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.sdk.cache.TLCache;
import io.reactivex.Completable;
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

public class SchemasRepo implements TLCache {

    protected final Logger logger = LoggerFactory.getLogger(SchemasRepo.class);
    private static Cache<String, Set<String>> schemasCache;
    private static Cache<String, String> eventSchemasCache;

    private SchemasRepo() {
        schemasCache = getNoExpireCache();
        eventSchemasCache = getNoExpireCache();
    }

    private static class SchemasRepoHolder {
        public static final SchemasRepo INSTANCE = new SchemasRepo();
    }

    public static SchemasRepo getInstance() {
        return SchemasRepoHolder.INSTANCE;
    }

    /**
     *  get schemas from resource schema folder
     * @return              - all schemas as a set of string
     */
    public Try<Set<String>> getSchemasFromResource() {
        return Try.ofNullable(getClass().getClassLoader().getResource("schemas"))
                .mapTry(resourceURL -> resourceURL.toURI())
                .map(uri -> Paths.get(uri))
                .flatMap(this::getSchemasFromDirPath);
    }

    /**
     * Start from a given path, read all schemas as a set of strings
     * @param dirPath       - a path for schema
     * @return              - all schemas as a set of string
     */
    public Try<Set<String>> getSchemasFromDirPath(Path dirPath) {
        return Try.ofNullable(dirPath)
                .mapTry(path -> Files.walk(path))
                .map(pathStream -> pathStream.filter(path -> path.toFile().isFile()))
                .map(this::readContentAsFromFileStream);
    }

    /**
     *
     * @param pathStream    - a stream of path
     * @return              - a set of string for each path's content
     */
    public Set<String> readContentAsFromFileStream(Stream<Path> pathStream) {
        return pathStream.map(this::readContentAsStringFromPath)
                .filter(s -> !Strings.isNullOrEmpty(s))
                .collect(Collectors.toSet());
    }

    /**
     *  read file contents as a string
     * @param path          - file path
     * @return              - string
     */
    public String readContentAsStringFromPath(Path path) {
        return Try.of(() -> new String(Files.readAllBytes(path)))
                .getOrElseGet(error -> {
                    String errMsg = String.format("fail to read content as string from the schema %s", path);
                    logger.error(errMsg, error);
                    return "";
                });
    }

    /**
     * get schemas for a given appName
     * @param appName       - appName
     * @return              - a set of string
     */
    public Set<String> getSchemasForApp(String appName) {
        return Try.ofNullable(schemasCache.getIfPresent(appName))
                .getOrElseGet(error -> {
                    String msg = String.format("no schemas found for app %s", appName);
                    logger.debug(msg);
                    return new HashSet<>();
                });

    }

    /**
     * append an set of given schemas to the existing schemas for an app
     * @param appName       - appName
     * @param newSchemas    - a set of new schemas that want to append
     * @return              - a Try to indicate succeed or not
     */
    public Try<Void> appendSchemasForApp(String appName, Set<String> newSchemas) {
        return Try.run(() -> {
            Set<String> allSchemas = getSchemasForApp(appName);
            allSchemas.addAll(newSchemas);
            schemasCache.put(appName, allSchemas);
        });
    }

    /**
     * load schemas from a given path and append the existing schemas for an app
     * @param appName       - appName
     * @param dirPath       - file path
     * @return              - a Try to indicate succeed or not
     */
    public Try<Void> appendSchemasForAppFromDirPath(String appName, Path dirPath) {
        return getSchemasFromDirPath(dirPath)
                .flatMap(schemas -> appendSchemasForApp(appName, schemas));
    }

    /**
     * replace the existing schemas with new schemas for an app
     * @param appName       - appName
     * @param schemas       - a set of new schemas that want to replace the existing schemas
     * @return              - a Try to indicate succeed or not
     */
    public Try<Void> putSchemasForApp(String appName, Set<String> schemas) {
        return Try.run(() -> {
            schemasCache.put(appName, schemas);
        });
    }

    /**
     * read schemas from resource and use that to replace the existing schemas for an app
     * @param appName       - appName
     * @param dirPath       - file path
     * @return              - a Try to indicate succeed or not
     */
    public Try<Void> putSchemasForAppFromDirPath(String appName, Path dirPath) {
        return getSchemasFromDirPath(dirPath)
                .flatMap(schemas -> putSchemasForApp(appName, schemas));
    }

    /**
     * remove the schemas from the cache for an app
     * @param appName       - appName
     * @return              - Completable
     */
    public Completable removeSchemasForApp(String appName) {
        return Completable.fromAction(() -> schemasCache.invalidate(appName))
                // TODO make sure to only invalidate that app's events
                // .andThen(Completable.fromAction(() -> eventSchemasCache.invalidateAll()))
                .doOnError(ex -> logger.error("Failed to remove schema from app: ", ex))
                .onErrorComplete();
    }

    /**
     * Return how many entries in schema repo, one app is one entry
     * @return              - cache size
     */
    public long getSchemasCount() {
        return schemasCache.size();
    }

    /**
     * Method to return schema for an event name
     *
     * @param eventName Event name
     * @return String
     */
    public Try<String> getSchemaForEvent(String eventName) {
        return Try.ofNullable(eventSchemasCache.getIfPresent(eventName))
                .orElse(() -> {
                    String msg = String.format("no schemas found for event %s", eventName);
                    logger.debug(msg);
                    return Try.failure(new HttpCodedException(HandlerErrorCode._400_BAD_REQUEST, msg));
                });
    }

    /**
     * Method to add schema for an event
     *
     * @param eventName Event Name
     * @param schema Schema associated for that event name
     * @return Try of Void
     */
    public Try<Void> appendSchemaForEvent(String eventName, String schema) {
        return Try.run(() -> {
            eventSchemasCache.put(eventName, schema);
        });
    }

    /**
     * Helper method to log event schema map
     */
    public void logEventsSchema() {
        eventSchemasCache
                .asMap()
                .forEach((key, value) -> logger.debug("Key: " + key + " Value: " + value));
    }
}
