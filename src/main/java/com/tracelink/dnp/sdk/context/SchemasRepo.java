package com.tracelink.dnp.sdk.context;

import com.google.common.cache.Cache;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;

import javax.annotation.Nonnull;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.TLApplicationVerticle.RELATIONSHIPS_KEY;
import static com.tracelink.dnp.sdk.TLApplicationVerticle.TYPES_KEY;

public class SchemasRepo implements TLCache {

    private static Cache<String, Map<String, String>> schemasCache;
    private ContextLogger contextLogger;
    private static SchemasRepo INSTANCE = null;

    private SchemasRepo(ContextLogger contextLogger) {
        schemasCache = getNoExpireCache();
        this.contextLogger = contextLogger;
    }

    /**
     * Get the singleton instance
     * @param contextLogger - The logger to use with the schema repo instance
     * @return schemaRepo
     */
    public static SchemasRepo getInstance(ContextLogger contextLogger) {
        if (INSTANCE == null) {
            INSTANCE = new SchemasRepo(contextLogger);
        }
        return INSTANCE;
    }

    /**
     * get schemas from resource schema folder
     *
     * @return - all schemas as a set of string
     */
    public Single<Map<String, String>> getSchemasFromResource() {

        return getSchemasFromResource(getClass());
    }

    /**
     * get schemas from resource schema folder
     *
     * @param clazz - Clazz to use classloader
     * @return - all schemas as a set of string
     */
    public Single<Map<String, String>> getSchemasFromResource(Class<?> clazz) {

        return Single.just(clazz.getClassLoader().getResource("schemas"))
                .doOnError(ex -> contextLogger.error("Failed to load directory", ex))
                .map(resourceURL -> resourceURL.toURI())
                .map(uri -> Paths.get(uri))
                .flatMap(dirPath -> getSchemasFromDirPath(dirPath));
    }

    /**
     * Start from a given path, read all schemas as a set of strings
     *
     * @param dirPath - a path for schema
     * @return - all schemas as a set of string
     */
    public Single<Map<String, String>> getSchemasFromDirPath(@Nonnull Path dirPath) {
        contextLogger.debug("Loading schemas from: " + dirPath.toString());
        List<Path> listOfFiles = Try.of(() -> Files.walk(dirPath)
                .collect(Collectors.toList()))
                .getOrElseGet(ex -> new ArrayList<>());
        return Observable.fromIterable(listOfFiles)
                .filter(file -> file.toFile().isFile())
                .toMap(p -> {
                    // saving folder name and event name as key
                    // eg events/something.json.v1, types/something.json.v2
                    String[] locationArray = p.toString().split("/");
                    int length = locationArray.length;
                    return locationArray[length - 2] + "/" + locationArray[length - 1];
                }, this::readContentAsStringFromPath)
                .doOnError(ex -> contextLogger.error("Failed to get schemas from path: "
                        + dirPath.toString()));
    }

    /**
     * read file contents as a string
     *
     * @param path - file path
     * @return - string
     */
    public String readContentAsStringFromPath(Path path) {
        return Try.of(() -> new String(Files.readAllBytes(path)))
                .getOrElseGet(error -> {
                    String errMsg = String.format("fail to read content as string from the schema %s", path);
                    contextLogger.error(errMsg, error);
                    return "";
                });
    }

    /**
     * get all schemas for a given appName
     *
     * @param appName - appName
     * @return - a set of string
     */
    public Map<String, String> getSchemasForApp(String appName) {
        return Try.ofNullable(schemasCache.getIfPresent(appName))
                .getOrElseGet(error -> new HashMap<>());
    }

    /**
     * Method to get list of schemas for types and relationships only
     *
     *  We extract schemas for objects which will be saved into worldview.
     *    There are 2 paths required:
     *      1. schemas/types
     *      2. schemas/relationships
     *
     * @param appName app name
     * @return List of Json Schemas as strings
     */
    public List<String> getListOfTypesAndRelationshipsSchemasForApp(String appName) {
        List<String> schemas = new ArrayList<>();
        Try.ofNullable(schemasCache.getIfPresent(appName))
                .getOrElseGet(error -> new HashMap<>())
                .forEach((key, value) -> {
                    if (key.startsWith(TYPES_KEY) || key.startsWith(RELATIONSHIPS_KEY)) {
                        schemas.add(value);
                    }
                });
        return schemas;
    }

    /**
     * load schemas from a given path and append the existing schemas for an app
     *
     * @param appName - appName
     * @param dirPath - file path
     * @return - a Try to indicate succeed or not
     */
    public Completable appendSchemasForAppFromDirPath(String appName, Path dirPath) {
        return getSchemasFromDirPath(dirPath)
                .flatMapCompletable(schemas -> appendSchemasForApp(appName, schemas));
    }

    /**
     * replace the existing schemas with new schemas for an app
     *
     * @param appName - appName
     * @param schemas - a set of new schemas that want to replace the existing schemas
     * @return - a Try to indicate succeed or not
     */
    public Completable putSchemasForApp(String appName, Map<String, String> schemas) {
        return Completable.fromAction(() -> schemasCache.put(appName, schemas));
    }

    /**
     * remove the schemas from the cache for an app
     *
     * @param appName - appName
     * @return - Try with success indication
     */
    // TODO Revisit this later upon undeploying manifest all the schemas associated with an app is removed
    //  which is wrong, only the schemas associated with module should be removed
    public Try<Void> removeSchemasForApp(String appName) {
        return Try.run(() -> schemasCache.invalidate(appName));
    }

    /**
     * Method to get schema as string for event and app
     *
     * @param appName   app name
     * @param eventName Event name
     * @return Try of String which is schema as string
     */
    public Try<String> getSchemaForEventAndApp(String appName, String eventName) {

        return Try.ofNullable(schemasCache.getIfPresent(appName))
                .mapTry(mapOfSchemas -> mapOfSchemas.get(eventName))
                .orElse(() -> {
                    String msg = String.format("Failed to load schema for event: "
                            + "%s and application: %s", eventName, appName);
                    contextLogger.error(msg);
                    return Try.failure(
                            new HttpCodedException(HandlerErrorCode._400_BAD_REQUEST, msg));
                });
    }

    /**
     * append a set of given eventname and schema to the existing event schemas for an app
     *
     * @param appName             - name for event
     * @param mapOfEventAndSchema - schema for event
     * @return - Try of Void
     */
    public Completable appendSchemasForApp(String appName, Map<String, String> mapOfEventAndSchema) {

        return Single.just(Optional.ofNullable(schemasCache.getIfPresent(appName)))
                .flatMap(op -> {
                    if (op.isPresent()) {
                        return Single.just(op.get());
                    } else {
                        return Single.just(new HashMap<String, String>());
                    }
                })
                .doOnSuccess(schemasForApp -> {
                    schemasForApp.putAll(mapOfEventAndSchema);
                    schemasCache.put(appName, schemasForApp);
                })
                .doOnError(ex -> contextLogger.error("Failed to load schemas in memory", ex))
                .ignoreElement()
                .onErrorComplete();
    }
}
