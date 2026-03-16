package com.tracelink.dnp.sdk.context;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import javax.annotation.Nonnull;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class SchemasRepo implements TLCache {
    public static final String TYPES_KEY = "types";
    public static final String RELATIONSHIPS_KEY = "relationships";
    public static final String ES_MAPPINGS_KEY = "esmappings";
    public static final String ES_SCHEMAS_KEY = "esschemas";
    public static final String VDB_SCHEMAS_KEY = "vdbschemas";
    public static final String VDB_MAPPINGS_KEY = "vdbmappings";
    public static final String LH_SCHEMAS_KEY = "lhschemas";
    private static final String DETECT_ES_MAPPING_KEY_REGEX
            = "^" + ES_MAPPINGS_KEY + "/([^:]+:[^:]+):v(\\d+)\\.mapping\\.json$";
    private static final Pattern DETECT_ES_MAPPING_KEY_PATTERN = Pattern.compile(DETECT_ES_MAPPING_KEY_REGEX);
    private static final List<String> SCHEMA_DIRS = Collections.unmodifiableList(
            Lists.newArrayList(
                    "/schemas/types",
                    "/schemas/relationships",
                    "/schemas/events",
                    "/schemas/esmappings",
                    "/schemas/esschemas",
                    "/schemas/vdbschemas",
                    "/schemas/vdbmappings"
            ));
    private final ConcurrentMap<String, ConcurrentMap<String, String>> schemasCache;
    private final ContextLogger contextLogger;
    private static SchemasRepo INSTANCE = null;
    private static final Object LOCK = new Object();
    private final List<SchemaRepoObserver> observers;

    private SchemasRepo(ContextLogger contextLogger) {
        this.schemasCache = new ConcurrentHashMap<>();
        this.contextLogger = contextLogger;
        this.observers = new CopyOnWriteArrayList<>();
    }

    /**
     * Get the singleton instance
     *
     * @param vertx         - The vertx instance
     * @param contextLogger - The logger to use with the schema repo instance
     * @return schemaRepo
     */
    public static SchemasRepo getInstance(Vertx vertx, ContextLogger contextLogger) {
        return getInstance(contextLogger);
    }

    /**
     * Get the singleton instance
     *
     * @param contextLogger - The logger to use with the schema repo instance
     * @return schemaRepo
     */
    @SuppressWarnings("DoubleCheckedLocking")
    public static SchemasRepo getInstance(ContextLogger contextLogger) {
        if (INSTANCE == null) {
            synchronized (LOCK) {
                if (INSTANCE == null) {
                    INSTANCE = new SchemasRepo(contextLogger);
                }
            }
        }
        return INSTANCE;
    }

    /**
     * Reset the schemas repo.  Used by the unit tests.
     */
    void reset() {
        observers.clear();
        schemasCache.clear();
        INSTANCE = null;
    }

    /**
     * get schemas from resource schema folder
     *
     * @param clazz - Clazz to use classloader
     * @return - all schemas as a set of string
     */
    public Single<ConcurrentMap<String, String>> getSchemasFromResource(Class<?> clazz) {

        return Single.fromCallable(() -> clazz.getClassLoader().getResource("schemas"))
                .doOnError(ex -> contextLogger.error("Failed to load directory", ex))
                .map(URL::toURI)
                .map(Paths::get)
                .flatMap(this::getSchemasFromDirPath);
    }

    /**
     * Start from a given path, read all schemas as a set of strings
     *
     * @param dirPath - a path for schema
     * @return - all schemas as a set of string
     */
    public Single<ConcurrentHashMap<String,String>> getSchemasFromDirPath(@Nonnull Path dirPath) {
        contextLogger.debug("Loading schemas from: " + dirPath);
        List<Path> listOfFiles = Try.of(() -> {
            try (Stream<Path> path = Files.walk(dirPath)) {
                return path.collect(Collectors.toList());
            }
        }).getOrElseGet(ex -> new ArrayList<>());

        return Observable.fromIterable(listOfFiles)
                .filter(file -> file.toFile().isFile())
                .toMap(p -> {
                    // saving folder name and event name as key
                    // eg events/something.json.v1, types/something.json.v2
                    String[] locationArray = p.toString().split("/");
                    int length = locationArray.length;
                    return locationArray[length - 2] + "/" + locationArray[length - 1];
                }, this::readContentAsStringFromPath)
                .map(ConcurrentHashMap::new)
                .doOnError(ex -> contextLogger.error("Failed to get schemas from path: " + dirPath));
    }

    /**
     * read file contents as a string
     *
     * @param path - file path
     * @return - string
     */
    private String readContentAsStringFromPath(Path path) {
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
        return Maybe.defer(() -> Maybe.fromCallable(() -> schemasCache.getOrDefault(appName, Maps.newConcurrentMap())));
    }

    /**
     * Method to get list of elasticsearch mappings.
     * We extract mappings for documents to be indexed into elasticsearch
     *    Path require is schemas/esmappings
     *
     * @param appName app name
     * @return List of Json Schemas as strings
     */
    public List<String> getESMappingsForApp(String appName) {
        return schemasCache.getOrDefault(appName, Maps.newConcurrentMap())
                .entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(ES_MAPPINGS_KEY))
                .map(Map.Entry::getValue)
                .collect(Collectors.toList())
                .stream().map(SchemasRepo::removeTopLevelFields).collect(Collectors.toList());

    }

    /**
     * Method to get list of elasticsearch mappings.
     * We extract mappings for documents to be indexed into elasticsearch
     *    Path require is schemas/esmappings
     *
     * @param appName app name
     * @return List of Json Schemas as strings
     */
    public List<Triple<String, Integer, String>> getESMappingsWithSchemaInfo(String appName) {
        return schemasCache.getOrDefault(appName, Maps.newConcurrentMap())
                .entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(ES_MAPPINGS_KEY))
                .map(esMappingEntry -> {
                    String key = esMappingEntry.getKey();
                    String schemaId = "";
                    Integer schemaVersion = null;
                    String esMapping = esMappingEntry.getValue();
                    Matcher matcher = DETECT_ES_MAPPING_KEY_PATTERN.matcher(key);
                    try {
                        if (matcher.matches()) {
                            schemaId = matcher.group(1);
                            schemaVersion = Integer.parseInt(matcher.group(2));
                        } else {
                            throw new InternalException("Error encountered when "
                                    + " reading ES mapping from schemaRepo");
                        }

                    } catch (Exception ex) {
                        throw new InternalException(ex);
                    }

                    String esMappingToReturn = SchemasRepo.removeTopLevelFields(esMapping);
                    return Triple.of(schemaId, schemaVersion, esMappingToReturn);
                }).collect(Collectors.toList());
    }

    /***
     * This function removes the top level fields from the es mapping.
     * @param esMapping esMapping that is sourced from jar(for base type) or redis(for subtype)
     * @return Returns the mapping without the top level fields.
     */
    public static String removeTopLevelFields(String esMapping) {
        //Removing top level fields from mapping. Top level fields will be sent now through OSM.
        // Jira for this change TL-21169
        return Stream.of(esMapping.isEmpty()
                        ? new JsonObject()
                        : JsonObject.fromJson(esMapping).get())
                .map(property -> property.containsKey("properties")
                        ? property.getJsonObject("properties").stream()
                        .filter(entry ->
                                entry.getKey().contains(":"))
                                .collect(Collectors.toList())
                        .stream().map(entry -> {
                            ObjectMapper mapper = Json.IMPL.getMapper();
                            JsonObject schema = JsonObject.mapFrom(entry).get();
                            JsonNode schemaNode = mapper.valueToTree(schema);
                            ObjectNode mappingNode = mapper.createObjectNode();
                            if (schemaNode.has("map")) {
                                schemaNode = schemaNode.get("map");
                            }
                            mappingNode.replace("properties", schemaNode);
                            JsonNode jsonNode = mapper.valueToTree(mappingNode);
                            return jsonNode != null ? jsonNode.toString() : "";
                        }).findFirst().orElse("") : "")
                .findFirst().orElse("");
    }

    /**
     * Get the list of all applications in the repo.
     *
     * @return List of all applications in the repo
     */
    public List<String> getListOfApps() {
        return new ArrayList<>(schemasCache.keySet());
    }

    /**
     * Method to get list of schemas for types and relationships only
     * <p>
     * We extract schemas for objects which will be saved into worldview.
     * There are 2 paths required:
     * 1. schemas/types
     * 2. schemas/relationships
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
     * Method to get list of schemas for Elasticsearch only
     *
     * @param appName app name
     * @param schemaType key type
     * @return List of Json Schemas as strings
     */
    public List<String> getListOfESSchemasForAppNonRx(String appName, String schemaType) {
        return schemasCache.getOrDefault(appName, Maps.newConcurrentMap())
                .entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(schemaType))
                .map(Map.Entry::getValue)
                .collect(Collectors.toList());
    }

    /**
     * Method to get list of schemas for lakehouse only
     *
     * @param appName app name
     * @param schemaType key type
     * @return List of Json Schemas as strings
     */
    public List<String> getListOfLakehouseSchemasForAppNonRx(String appName, String schemaType) {
        return schemasCache.getOrDefault(appName, Maps.newConcurrentMap())
                .entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(schemaType))
                .map(Map.Entry::getValue)
                .collect(Collectors.toList());
    }

    /**
     * Method to get list of schemas for types and relationships only
     * <p>
     * We extract schemas for objects which will be saved into worldview.
     * There are 2 paths required:
     * 1. schemas/types
     * 2. schemas/relationships
     *
     * @param appName app name
     * @return List of Json Schemas as strings
     */
    public List<String> getListOfTypesAndRelationshipsSchemasForAppNonRx(String appName) {
        return schemasCache.getOrDefault(appName, Maps.newConcurrentMap())
                .entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(TYPES_KEY)
                        || entry.getKey().startsWith(RELATIONSHIPS_KEY)
                )
                .map(Map.Entry::getValue)
                .collect(Collectors.toList());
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
                .flatMapCompletable(schemas -> appendSchemasForApp(appName, schemas, null));
    }

    /**
     * replace the existing schemas with new schemas for an app
     *
     * @param appName - appName
     * @param schemas - a set of new schemas that want to replace the existing schemas
     * @return Completable
     */
    public Completable putSchemasForApp(String appName, ConcurrentMap<String, String> schemas) {
        return Completable.fromAction(() -> schemasCache.put(appName, schemas))
                .andThen(Completable.defer(() -> notify(appName, schemas, null)));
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
        return Completable.fromAction(() -> schemasCache.remove(appName))
                .andThen(Completable.defer(() -> notifyRemove(appName)));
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
                .flatMap(mapOfSchemas -> Maybe.fromCallable(() -> mapOfSchemas.get(eventName)))
                .onErrorResumeNext(e -> {
                    String msg = String.format("Failed to load schema for event: "
                            + "%s and application: %s", eventName, appName);
                    contextLogger.error(msg);
                    return Maybe.error(new BadRequestException(msg));
                });
    }

    /**
     * Append a set of given eventname and schema to the existing event schemas for an app
     *
     * @param appName - Application name
     * @param schemas - Map of schema names to schemas
     * @param moduleContext - Module context
     * @return Completable
     */
    public Completable appendSchemasForApp(String appName, Map<String, String> schemas, ModuleContext moduleContext) {
        contextLogger.debug(() -> "SchemasRepo appendSchemasForApp called. appName: " + appName
                + ", schemas.size: " + schemas.size()
                + ", moduleContext: " + (moduleContext == null ? "null" : moduleContext.toString()));

        return Single.fromCallable(() -> {
            Map<String, String> newSchemas = Maps.newHashMap();
            schemasCache.compute(appName, (name, map) -> {
                if (map == null) {
                    newSchemas.putAll(schemas);
                    return new ConcurrentHashMap<>(schemas);
                } else {
                    newSchemas.putAll(Maps.difference(map, schemas).entriesOnlyOnRight());
                    map.putAll(schemas);
                    return map;
                }
            });
            contextLogger.debug(() -> "SchemasRepo appendSchemasForApp called appName: "
                    + appName + ". schemasCache.size: " + schemasCache.get(appName).size()
                    + ", newSchemas: " + newSchemas);
            return newSchemas;
        }).flatMapCompletable(newSchemas -> notify(appName, newSchemas, moduleContext)
                .doOnError(error -> handleNotifyError(appName, newSchemas, error))
        );
    }

    private void handleNotifyError(String appName, Map<String, String> newSchemas, Throwable error) {
        int schemaCntForApp = schemasCache.get(appName).size();
        contextLogger.debug(() -> "Error in notify method for appName: " + appName
                + ". test1 schemasCache.size: " + schemaCntForApp
                + ", newSchemas: " + newSchemas.size());

        schemasCache.computeIfPresent(appName, (name, existingSchemas) -> {
            for (String schemaKey : newSchemas.keySet()) {
                contextLogger.debug("Error in notify method for appName: " + appName
                        + ". test2 Removing schemaKey: " + schemaKey);
                existingSchemas.remove(schemaKey);
            }
            return existingSchemas.isEmpty() ? null : existingSchemas;
        });
        contextLogger.debug(() -> "Error in notify method for appName: " + appName
                + ". test3 schemasCache.size: " + schemaCntForApp
                + ", newSchemas: " + newSchemas.size()
                + ", Error Message: " + error.getMessage());
    }

    private Completable notify(String appName, Map<String, String> newItems, ModuleContext moduleContext) {
        if (MapUtils.isEmpty(newItems)) {
            return Completable.complete();
        }

        if (!observers.isEmpty()) {
            contextLogger.trace(() -> String.format("Schemas added, notifying %d observers for %s %s",
                    observers.size(), appName, newItems));
        }

        List<Completable> updateTasks = observers.stream()
                .map(observer -> Completable.complete()
                .observeOn(Schedulers.io())
                .andThen(Completable.defer(() -> observer.update(this, appName, newItems, moduleContext)))
                        .doOnComplete(() -> contextLogger.trace("Notification is successful to observer {} for {}",
                                observer.getClass(), appName))
                        .doOnError(ex -> {
                            var errorLog = String.format("Error while notifying observer %s of schema changes for %s",
                                    observer.getClass(), appName);
                            contextLogger.error(errorLog, ex);
                        }))
                .collect(Collectors.toList());
        return Completable.mergeDelayError(updateTasks);
    }

    private Completable notifyRemove(String appName) {
        contextLogger.trace("Application %s removed, notifying %d observers", appName, observers.size());
        List<Completable> removeTasks = observers.stream()
                .map(observer -> observer.remove(this, appName))
                .collect(Collectors.toList());
        return Completable.mergeDelayError(removeTasks).observeOn(Schedulers.io());
    }

    /**
     * Add an observer that is notified when schemas are added or removed.
     *
     * @param observer - Observer to add
     */
    public void addListener(SchemaRepoObserver observer) {
        this.observers.add(observer);
        List<Completable> updateTasks = this.schemasCache.entrySet().stream()
                .filter(entry -> MapUtils.isNotEmpty(entry.getValue()))
                .map(entry -> observer.update(this, entry.getKey(), entry.getValue(),
                        null))
                .collect(Collectors.toList());
        Completable.mergeDelayError(updateTasks)
                .onErrorComplete()
                .subscribeOn(Schedulers.io())
                .subscribe();
    }

    /**
     * Remove the given observer.
     *
     * @param observer - Observer to remove
     */
    public void removeListener(SchemaRepoObserver observer) {
        this.observers.remove(observer);
    }

    /**
     * Method to load JS handlers schemas from file locations to cache
     *
     * @param moduleContext ModuleContext used for getting app and module name
     * @param moduleClass   Class used to load resources
     * @return Completable
     */
    public Maybe<Map<String, String>> loadJarSchemasToCacheRepo(ModuleContext moduleContext, Class<?> moduleClass) {
        return loadSchemasToCacheRepo(moduleContext, new JarInputStreamFetcher(moduleClass, contextLogger));
    }

    /**
     * Method to load JAR handlers schemas from file locations to cache
     *
     * @param moduleContext   ModuleContext used for getting app and module name
     * @return Completable
     */
    public Maybe<Map<String, String>> loadJsSchemasToCacheRepo(ModuleContext moduleContext) {
        String moduleDirectory = moduleContext.getDeployedAt();
        List<String> schemasDirs = SCHEMA_DIRS.stream()
                .map(dir -> (moduleDirectory + dir).replace("//", "/"))
                .collect(Collectors.toList());
        return loadSchemasToCacheRepo(moduleContext, new JsInputStreamFetcher(schemasDirs, contextLogger));
    }

    private Maybe<Map<String, String>> loadSchemasToCacheRepo(ModuleContext moduleContext,
            InputStreamFetcher inputStreamFetcher) {
        String appName = moduleContext.getApplicationName();
        contextLogger.debug(() -> "loadSchemasToCacheRepo appName: " + appName
                + ", moduleContext: " + (moduleContext != null ? moduleContext.toString() : "null"));
        return listTypesRelationshipsAndEvents(inputStreamFetcher)
                .flatMapCompletable(listOfRelationshipsAndEvents ->
                        Observable.fromIterable(listOfRelationshipsAndEvents)
                                .flatMapSingle(filePath ->
                                        Single.fromCallable(() -> inputStreamFetcher.getContent(filePath))
                                                .map(schema -> {
                                                    // saving folder name and event name as key
                                                    // eg events/something.json.v1, types/something.json.v2
                                                    String[] locationArray = filePath.split("/");
                                                    int length = locationArray.length;
                                                    String key = locationArray[length - 2] + "/"
                                                            + locationArray[length - 1];
                                                    return Pair.of(key, schema);
                                                }))
                                .toMap(Pair::getLeft, Pair::getRight)
                                .flatMapCompletable(mapOfTypesAndSchema ->
                                        appendSchemasForApp(appName, mapOfTypesAndSchema, moduleContext)))
                //printing schemas that were loaded
                .andThen(getSchemasForApp(appName)
                        .doOnSuccess(schemasForApp -> {
                            if (contextLogger.isTraceEnabled()) {
                                contextLogger.trace("The schemas are listed below:");
                                schemasForApp.forEach((eventName, schema) ->
                                        contextLogger.trace("Schema for: " + eventName));
                                contextLogger.trace("Done listing all schemas");
                            }
                        })
                );
    }

    /**
     * Helper method to return list of file location containing schema for events, types and relationships
     *
     * @param inputStreamFetcher the input stream fetcher.
     * @return List of String
     */
    private static Single<List<String>> listTypesRelationshipsAndEvents(InputStreamFetcher inputStreamFetcher) {
        return Observable.fromIterable(inputStreamFetcher.getSchemasDirectories())
                .flatMapIterable(location -> {
                    try (InputStream resourceStream = inputStreamFetcher.getInputStream(location)) {
                        return Try.of(() -> IOUtils.readLines(resourceStream, Charset.defaultCharset()))
                                .orElse(Lists.newArrayList())
                                .stream()
                                .map(str -> location + "/" + str)
                                .collect(Collectors.toList());
                    } catch (Exception ex) {
                        return Lists.newArrayList();
                    }
                })
                .toList();
    }

    private abstract static class InputStreamFetcher {
        private final List<String> schemasDirectories;
        private final ContextLogger logger;

        InputStreamFetcher(List<String> schemasDirectories, ContextLogger logger) {
            this.schemasDirectories = schemasDirectories;
            this.logger = logger;
        }

        abstract InputStream getInputStream(String filePath) throws IOException;

        List<String> getSchemasDirectories() {
            return this.schemasDirectories;
        }

        String getContent(String filePath) {
            return Try.of(() -> {
                try (InputStream is = getInputStream(filePath)) {
                    return IOUtils.toString(is, Charset.defaultCharset());
                }
            }).getOrElseGet(ex -> {
                logger.error("Failed to read schema file " + filePath, ex);
                return "";
            });
        }
    }

    @SuppressWarnings("rawtypes")
    private static class JarInputStreamFetcher extends InputStreamFetcher {
        private final Class clazz;

        private JarInputStreamFetcher(Class clazz, ContextLogger logger) {
            super(SCHEMA_DIRS, logger);
            this.clazz = clazz;
        }

        public InputStream getInputStream(String filePath) {
            return this.clazz.getResourceAsStream(filePath);
        }
    }

    private static class JsInputStreamFetcher extends InputStreamFetcher {

        private JsInputStreamFetcher(List<String> schemasDirectories, ContextLogger logger) {
            super(schemasDirectories, logger);
        }

        @Override
        public InputStream getInputStream(String filePath) throws IOException {
            return Paths.get(filePath).toUri().toURL().openStream();
        }
    }
}
