package com.tracelink.dnp.sdk.context;

import com.google.common.base.Strings;
import com.google.common.cache.Cache;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class SchemasRepo implements TLCache {

    private static Cache<String, Set<String>> typesSchemasCache;
    private static Cache<String, Map<String, String>> eventSchemasCache;
    protected final Logger logger = LoggerFactory.getLogger(SchemasRepo.class);

    private SchemasRepo() {
        typesSchemasCache = getNoExpireCache();
        eventSchemasCache = getNoExpireCache();
    }

    public static SchemasRepo getInstance() {
        return SchemasRepoHolder.INSTANCE;
    }

    /**
     * get schemas from resource schema folder
     *
     * @return - all schemas as a set of string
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
     *
     * @param appName - appName
     * @return - a set of string
     */
    public Set<String> getSchemasForApp(String appName) {
        return Try.ofNullable(typesSchemasCache.getIfPresent(appName))
                .getOrElseGet(error -> {
                    String msg = String.format("no schemas found for app %s", appName);
                    logger.debug(msg);
                    return new HashSet<>();
                });

    }

    /**
     * append an set of given schemas to the existing schemas for an app
     *
     * @param appName    - appName
     * @param newSchemas - a set of new schemas that want to append
     * @return - a Try to indicate succeed or not
     */
    public Try<Void> appendSchemasForApp(String appName, Set<String> newSchemas) {
        return Try.run(() -> {
            Set<String> allSchemas = getSchemasForApp(appName);
            allSchemas.addAll(newSchemas);
            typesSchemasCache.put(appName, allSchemas);
        });
    }

    /**
     * load schemas from a given path and append the existing schemas for an app
     *
     * @param appName - appName
     * @param dirPath - file path
     * @return - a Try to indicate succeed or not
     */
    public Try<Void> appendSchemasForAppFromDirPath(String appName, Path dirPath) {
        return getSchemasFromDirPath(dirPath)
                .flatMap(schemas -> appendSchemasForApp(appName, schemas));
    }

    /**
     * replace the existing schemas with new schemas for an app
     *
     * @param appName - appName
     * @param schemas - a set of new schemas that want to replace the existing schemas
     * @return - a Try to indicate succeed or not
     */
    public Try<Void> putSchemasForApp(String appName, Set<String> schemas) {
        return Try.run(() -> {
            typesSchemasCache.put(appName, schemas);
        });
    }

    /**
     * read schemas from resource and use that to replace the existing schemas for an app
     *
     * @param appName - appName
     * @param dirPath - file path
     * @return - a Try to indicate succeed or not
     */
    public Try<Void> putSchemasForAppFromDirPath(String appName, Path dirPath) {
        return getSchemasFromDirPath(dirPath)
                .flatMap(schemas -> putSchemasForApp(appName, schemas));
    }

    /**
     * remove the schemas from the cache for an app
     *
     * @param appName - appName
     * @return - a Try to indicate succeed or not
     */
    public Try<Void> removeSchemasForApp(String appName) {
        return Try.run(() -> {
            typesSchemasCache.invalidate(appName);
        });
    }

    /**
     * Return how many entries in schema repo, one app is one entry
     *
     * @return - cache size
     */
    public long getSchemasCount() {
        return typesSchemasCache.size();
    }

    /**
     * Method to return schema for an event name for that app
     *
     * @param appName   app name
     * @param eventName Event name
     * @return Try of String which is schema
     */
    public Try<String> getEventSchemaForEventAndApp(String appName, String eventName) {
        return Try.ofNullable(eventSchemasCache.getIfPresent(appName))
                .mapTry(mapOfEventSchemas -> mapOfEventSchemas.get(eventName))
                .orElse(() -> {
                    String msg = String.format("Failed to load schema for event: "
                                    + "%s and application: %s", eventName, appName);
                    logger.error(msg);
                    return Try.failure(
                            new HttpCodedException(HandlerErrorCode._400_BAD_REQUEST, msg));
                });
    }

    /**
     * append a set of given eventname and schema to the existing event schemas for an app
     *
     * @param eventName   - name for event
     * @param schema - schema for event
     * @return - Try of Void
     */
    public Try<Void> appendEventSchemaForApp(String eventName, String schema) {
        return Try.run(() -> {
            // get app name from event name
            // we probably need a better way of getting app name
            String appName = eventName.split(":")[0].split("/")[3];
            Map<String, String> eventsSchemaForApp = eventSchemasCache.getIfPresent(appName);
            if (eventsSchemaForApp == null) {
                eventsSchemaForApp = new HashMap<>();
            }
            eventsSchemaForApp.put(eventName, schema);
            eventSchemasCache.put(appName, eventsSchemaForApp);
        })
                .orElse(() -> {
                    String msg = String.format("failed to load schema for %s", eventName);
                    logger.debug(msg);
                    logger.debug("Schema provided: " + schema);
                    return Try.failure(
                            new HttpCodedException(HandlerErrorCode._400_BAD_REQUEST, msg));
                });
    }

    /**
     * get schemas for a given appName
     *
     * @param appName - appName
     * @return - a map of string, string
     */
    public Map<String, String> getAllEventSchemasForApp(String appName) {
        return Try.ofNullable(eventSchemasCache.getIfPresent(appName))
                .getOrElseGet(error -> {
                    String msg = String.format("no schemas found for app %s", appName);
                    logger.debug(msg);
                    return new HashMap<>();
                });
    }

    /**
     * Helper method to log event schema map
     */
    public void logEventsSchema() {
        logger.debug("Total apps loaded for event schemas: " + eventSchemasCache.size());
        eventSchemasCache
                .asMap()
                .forEach((app, eventSchemas) -> {
                    logger.debug("Total event schemas loaded for: " + app + ": "
                            + eventSchemas.size());
                    logger.debug("Displaying events for app: " + app);
                    eventSchemas.forEach((eventName, schema) ->
                            logger.debug("EventName: " + eventName + " Schema: " + schema));
                });
    }

    private static class SchemasRepoHolder {
        public static final SchemasRepo INSTANCE = new SchemasRepo();
    }
}
