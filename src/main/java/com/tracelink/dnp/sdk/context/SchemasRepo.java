package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import javax.annotation.Nonnull;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.TLApplicationVerticle.RELATIONSHIPS_KEY;
import static com.tracelink.dnp.sdk.TLApplicationVerticle.TYPES_KEY;
import static com.tracelink.dnp.sdk.TLApplicationVerticle.ES_MAPPINGS_KEY;


public class SchemasRepo implements TLCache {

    private ConcurrentHashMap<String, Map<String, String>> schemasCache;
    private ContextLogger contextLogger;
    private static SchemasRepo INSTANCE = null;
    private static final Object LOCK = new Object();
    private Vertx vertx;
    private List<SchemaRepoObserver> observers;

    private SchemasRepo(Vertx vertx, ContextLogger contextLogger) {
        schemasCache = new ConcurrentHashMap<>();
        this.contextLogger = contextLogger;
        this.vertx = vertx;
        observers = Lists.newArrayList();
    }

    /**
     * Get the singleton instance
     * @param vertx - The vertx instance
     * @param contextLogger - The logger to use with the schema repo instance
     * @return schemaRepo
     */
    public static SchemasRepo getInstance(Vertx vertx, ContextLogger contextLogger) {
        if (INSTANCE == null) {
            synchronized (LOCK) {
                if (INSTANCE == null) {
                    INSTANCE = new SchemasRepo(vertx, contextLogger);
                }
            }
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
    public Maybe<Map<String, String>> getSchemasForApp(String appName) {
        return vertx.rxExecuteBlocking(promise -> {
            var output = schemasCache.getOrDefault(appName, Maps.newHashMap());
            promise.complete(output);
        });
    }

    /**
     * Method to get list of elasticsearch mappings
     *
     *  We extract mappings for documents to be indexed into elasticsearch
     *    Path require is schemas/es_mappings
     *
     * @param appName app name
     * @return List of Json Schemas as strings
     */
    public Maybe<List<String>> getESMappingsForApp(String appName) {
        return getSchemasForApp(appName)
                .map(appSchemas -> appSchemas.entrySet().stream()
                        .filter(entry -> entry.getKey().startsWith(ES_MAPPINGS_KEY)
                        )
                        .map(Map.Entry::getValue)
                        .collect(Collectors.toList())
                );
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
    public Maybe<List<String>> getListOfTypesAndRelationshipsSchemasForApp(String appName) {
        return getSchemasForApp(appName)
                .map(appSchemas -> appSchemas.entrySet().stream()
                        .filter(entry -> entry.getKey().startsWith(TYPES_KEY)
                                || entry.getKey().startsWith(RELATIONSHIPS_KEY)
                        )
                        .map(Map.Entry::getValue)
                        .collect(Collectors.toList())
                );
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
        return vertx.rxExecuteBlocking(promise -> {
            Try.run(() -> schemasCache.put(appName, schemas))
                    .onSuccess(() -> {
                        notify(appName, schemas);
                        promise.complete();
                    })
                    .onFailure(promise::fail);
        }).ignoreElement();
    }

    /**
     * remove the schemas from the cache for an app
     *
     * @param appName - appName
     * @return - Try with success indication
     */
    // TODO Revisit this later upon undeploying manifest all the schemas associated with an app is removed
    //  which is wrong, only the schemas associated with module should be removed
    public Completable removeSchemasForApp(String appName) {
        return vertx.rxExecuteBlocking(promise -> {
            Try.run(() -> schemasCache.remove(appName))
                    .onSuccess(() -> {
                        notifyRemove(appName);
                        promise.complete();
                    })
                    .onFailure(promise::fail);
        }).ignoreElement();
    }

    /**
     * Method to get schema as string for event and app
     *
     * @param appName   app name
     * @param eventName Event name
     * @return Try of String which is schema as string
     */
    public Maybe<String> getSchemaForEventAndApp(String appName, String eventName) {
        return getSchemasForApp(appName)
                .map(mapOfSchemas -> mapOfSchemas.get(eventName))
                .onErrorResumeNext(e -> {
                    String msg = String.format("Failed to load schema for event: "
                            + "%s and application: %s", eventName, appName);
                    contextLogger.error(msg);
                    return Maybe.<String>error(new BadRequestException(msg));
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
        return vertx.rxExecuteBlocking(promise -> {
            var schemasForApp = schemasCache.getOrDefault(appName, Maps.newHashMap());
            schemasForApp.putAll(mapOfEventAndSchema);
            Try.run(() -> schemasCache.put(appName, schemasForApp))
                        .onSuccess(() -> {
                            notify(appName, schemasForApp);
                            promise.complete();
                        })
                        .onFailure(promise::fail);
        })
        .doOnError(ex -> contextLogger.error("Failed to load schemas in memory", ex))
        .ignoreElement()
        .onErrorComplete();
    }

    private void notify(String appName, Map<String, String> newItems) {
        contextLogger.info("Schemas added notifing observers {}", observers.size());
        this.observers.forEach(observer -> observer.update(this, appName, newItems));
    }

    private void notifyRemove(String appName) {
        this.observers.forEach(observer -> observer.remove(this, appName));
    }

    public void addListener(SchemaRepoObserver observer) {
        this.observers.add(observer);
    }

    public void removeListener(SchemaRepoObserver observer) {
        this.observers.remove(observer);
    }
}
