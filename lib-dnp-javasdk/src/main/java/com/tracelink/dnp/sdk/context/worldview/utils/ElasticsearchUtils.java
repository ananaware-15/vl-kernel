package com.tracelink.dnp.sdk.context.worldview.utils;

import com.carrotsearch.hppc.procedures.ObjectProcedure;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.synchronize.Uniqueness;
import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchActionType;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.admin.indices.settings.get.GetSettingsRequest;
import org.elasticsearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.elasticsearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.indices.GetIndexTemplatesRequest;
import org.elasticsearch.client.indices.GetIndexTemplatesResponse;
import org.elasticsearch.client.indices.GetMappingsRequest;
import org.elasticsearch.client.indices.IndexTemplatesExistRequest;
import org.elasticsearch.client.indices.PutIndexTemplateRequest;
import org.elasticsearch.client.indices.PutMappingRequest;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentFactory;
import org.elasticsearch.common.xcontent.XContentType;
import org.elasticsearch.rest.RestStatus;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.nio.charset.Charset;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.Map;
import java.util.HashMap;
import java.util.EnumSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.QUERY_ALL_REGEX;

public class ElasticsearchUtils {

    private static final String LOCK_NAME = "push-es-mapping-lock";

    /**
     * Stripping off null from the Java Map recursively
     *
     * @param object Return value need to be object for handling recursive call
     * @return a Map without null values, or object as-is if it is not a Map
     */
    public static Object stripOffNullFromMap(Object object) {
        if (object instanceof Map) {
            Map<String, Object> map = (Map<String, Object>) object;
            return map.entrySet()
                    .stream()
                    .filter(entry -> ObjectUtils.allNotNull(entry.getKey(), entry.getValue()))
                    .map(entry -> new AbstractMap.SimpleEntry<>(entry.getKey(),
                            stripOffNullFromMap(entry.getValue())))
                    .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        } else if (object instanceof List) {
            List<Object> list = (List<Object>) object;
            return list.stream().filter(Objects::nonNull).map(ElasticsearchUtils::stripOffNullFromMap)
                    .collect(Collectors.toList());
        } else {
            return object;
        }
    }

    /**
     * Load Elasticsearch mapping using Esmapping input
     *
     * @param restHighLevelClient   Elasticsearch Java REST High Level Client
     * @param contextLogger         contextLogger
     * @param newEsMappings         Esmapping to load
     * @return Responses for mapping loading operations {@code List<{@link AcknowledgedResponse}>}
     */
    public static List<AcknowledgedResponse> loadElasticsearchMapping(RestHighLevelClient restHighLevelClient,
                                                                      ContextLogger contextLogger,
                                                                      List<String> newEsMappings) {

        return newEsMappings.stream()
                .flatMap(mapping -> {
                    return Arrays.stream(ESIndexTypeEnum.values()).distinct()
                            .map(type -> makeMappingRequest(type, mapping, restHighLevelClient, contextLogger));
                })
                .collect(Collectors.toList());
    }

    /**
     * Get Elasticsearch mappings from both SchemaRepo and elasticsearch/mappings if exists
     *
     * @param vertx            Vertx instance
     * @param appName          Application name
     * @param contextLogger    contextLogger
     * @return List of elasticsearch mapping files content
     */
    public static List<String> getElasticsearchMapping(Vertx vertx, String appName, ContextLogger contextLogger) {
        List<String> esMapping = SchemasRepo.getInstance(vertx, contextLogger)
                .getESMappingsForApp(appName);

        // disable indexing fields not yet specified in the mapping
        esMapping.add("{\"dynamic\": \"strict\"}");
        return esMapping;
    }

    /**
     * Retrieves the Elasticsearch mapping stored field set for a given schema Id, subTypeName and application name.
     *
     * @param appName       The Name of the application
     * @param baseSchemaId  schemaId sent in the request
     * @param solutionId    solutionId from the application running on this kernel
     * @param subTypeName   Subtype sent in the request
     * @param contextLogger Instance to log messages
     * @param rcl Redis Client to query SMDM Customization Table
     * @param indexType The index type for which this ES request is being processed.
     * @param restHighLevelClient ES client to later push the mapping to opensearch.
     * @return a {@code Maybe} object representing the stored field set for the mapping, or an empty
     */
    public static Maybe<Set<Pair<String, Boolean>>> getESMappingFieldSet(String appName, String baseSchemaId,
                                                                String subTypeName, String solutionId,
                                                                ContextLogger contextLogger,
                                                                Single<TLRedisClient> rcl,
                                                                ESIndexTypeEnum indexType,
                                                                RestHighLevelClient restHighLevelClient) {
        return ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, baseSchemaId,
                subTypeName, solutionId, contextLogger, rcl, indexType, restHighLevelClient)
                .map(localCacheEntry -> localCacheEntry.getMappingFieldsSet());
    }

    /**
     * Retrieves the Elasticsearch mapping stored field set for a given schema Id, subTypeName and application name.
     * Additionally also provides details about the providerName set for a given subtype in redis.
     *
     * @param appName       The Name of the application
     * @param baseSchemaId  schemaId sent in the request
     * @param solutionId    solutionId from the application running on this kernel
     * @param subTypeName   Subtype sent in the request
     * @param cl Instance to log messages
     * @param rl Redis Client to query SMDM Customization Table
     * @param index The index type for which this ES request is being processed.
     * @param es ES client to later push the mapping to opensearch.
     * @return a {@code Maybe} object representing the stored field set for the mapping, or an empty
     */
    public static
            Maybe<ElasticsearchCustomizationCache
            .ElasticsearchCustomizationCacheBundledEntry> getElasticsearchCustomizationCacheEntry(String appName,
                                                                                              String baseSchemaId,
                                                                                              String subTypeName,
                                                                                              String solutionId,
                                                                                              ContextLogger cl,
                                                                                              Single<TLRedisClient> rl,
                                                                                              ESIndexTypeEnum index,
                                                                                              RestHighLevelClient es) {
        return ElasticsearchCustomizationCache.getElasticsearchCustomizationEntry(appName, baseSchemaId, subTypeName,
                solutionId, cl, rl, index, es);
    }


    /**
     * Pushes the mapping to the specified index type in OpenSearch. Ensures proper locking and robust error handling.
     *
     * @param dnpContextRx        The DnpContextRx instance for distributed lock and synchronization.
     * @param type                The index type to which the mapping should be pushed.
     * @param mapping             The OpenSearch mapping to be pushed.
     * @param restHighLevelClient The OpenSearch client used for making the request.
     * @param redisClient         The redis client used for making the request.
     * @param contextLogger       The logger for logging execution details.
     * @return An AcknowledgedResponse indicating the success of the operation.
     * @throws InternalServerErrorException InternalServerErrorException
     */
    public static AcknowledgedResponse makeMappingRequestWithLock(DnpContextRx dnpContextRx,
                                                                  ESIndexTypeEnum type,
                                                                  String mapping,
                                                                  RestHighLevelClient restHighLevelClient,
                                                                  RedisClient redisClient,
                                                                  ContextLogger contextLogger)
            throws InternalServerErrorException, InterruptedException {

        final String LOCK_NAME = "push-es-mapping-lock";
        final String uuid = UUID.randomUUID().toString();
        contextLogger.info("Attempting to push mapping for index type: {} with UUID: {}", type, uuid);
        final var esMappingPushLockClient = dnpContextRx.synchronization().lock(LOCK_NAME + "-"
                + type.name().toLowerCase(), EnumSet.of(Uniqueness.MODULE, Uniqueness.MANIFEST));

        String actualLockName = "Unknown";
        try {
            try {
                Field lockNameField = esMappingPushLockClient.getClass().getDeclaredField("name");
                lockNameField.setAccessible(true);
                actualLockName = (String) lockNameField.get(esMappingPushLockClient);
            } catch (NoSuchFieldException e) {
                contextLogger.warn("Field 'lockName' not found in class: {}, UUID: {}",
                        esMappingPushLockClient.getClass().getName(), uuid);
            } catch (IllegalAccessException e) {
                contextLogger.error("Error accessing 'lockName' field in class: {}, UUID: {}",
                        esMappingPushLockClient.getClass().getName(), uuid);
            }

            // TODO check for success entry in Redis, if found then return from the flow
            if (redisClient != null) {
                if (redisClient.rxGetKey(actualLockName, contextLogger).blockingGet().equals("success")) {
                    contextLogger.debug("Not pushing the mapping again since, it has already been pushed by another pod");
                    return new AcknowledgedResponse(true);
                }
            }

            LockClientRx lockAcquired = esMappingPushLockClient.tryAcquire(0, 180000,
                    TimeUnit.MILLISECONDS).blockingGet();
            // If lock is null then something went wrong. Need to bubble up the error
            if (lockAcquired == null) {
                contextLogger.warn("Failed to acquire lock: {} for UUID: {}", LOCK_NAME, uuid);
                throw new InternalServerErrorException("Unable to acquire lock for pushing ES mapping");
            }
            contextLogger.info("Lock acquired with lockName: {}, UUID: {}", actualLockName, uuid);

            try {
                // TODO Perform the mapping update operation
                Thread.sleep(2900); // Delay to check race-condition case
                contextLogger.info("Mapping successfully pushed for type: {}, UUID: {}", type, uuid);
                // TODO put success entry in Redis with actualLockName key
                if (redisClient != null) {
                    redisClient.setKeyWithExpiry(actualLockName, 900, "success", contextLogger).blockingGet();
                }
                return new AcknowledgedResponse(true); // Dummy response for now
            } finally {
                // Ensure the lock is released
                String finalActualLockName = actualLockName;
                esMappingPushLockClient.release().subscribe(
                        () -> contextLogger.info("Lock released lock: {}, UUID: {}",
                                finalActualLockName, uuid),
                        err -> contextLogger.error("Error releasing lock : {}, UUID: {}, Message: {}",
                                finalActualLockName, uuid, err.getMessage())
                );
            }
        } catch (Exception e) {
            if (e.getCause() instanceof TimeoutException) {
                Thread.sleep(3000);
                contextLogger.debug("TimeoutException while acquiring lock: {}, UUID: {}, Message: {}",
                        actualLockName, uuid, e.getMessage());
                contextLogger.debug("About to call makeMappingRequestWithLock after a 3 second sleep");
                makeMappingRequestWithLock(dnpContextRx, type, mapping,
                                    restHighLevelClient, redisClient, contextLogger);
            } else {
                contextLogger.error("Error in makeMappingRequestWithLock for UUID: {}, Message: {}",
                        uuid, e.getMessage());
                throw new InternalServerErrorException("Error while pushing ES mapping", e);
            }
        }
        return new AcknowledgedResponse(true); // Dummy response for now
    }


    /***
     * This method will push the mapping to the specified indextype in opensearch. Then check if template exists
     * for that particular index and updates the mapping in the template too.
     * @param type Index to which the mapping should be pushed.
     * @param mapping The ES Mapping to be pushed.
     * @param restHighLevelClient The ES Client used to push the mapping.
     * @param contextLogger Logger.
     * @return Response.
     */
    public static AcknowledgedResponse makeMappingRequest(ESIndexTypeEnum type,
                                                           String mapping,
                                                           RestHighLevelClient restHighLevelClient,
                                                           ContextLogger contextLogger) {
        AtomicReference<Map<String, Object>> mappingFromServer = new AtomicReference<>(new HashMap<>());
        return Try.of(() -> {
            PutMappingRequest request = new PutMappingRequest(BaseElasticsearchClient
                    .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.WRITE));
            request.source(mapping, XContentType.JSON);
            var response = restHighLevelClient.indices().putMapping(request, RequestOptions.DEFAULT);

            GetMappingsRequest getMappingsRequest = new GetMappingsRequest()
                    .indices(BaseElasticsearchClient
                            .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.WRITE));
            var getMappingsResponse = restHighLevelClient.indices()
                    .getMapping(getMappingsRequest, RequestOptions.DEFAULT);
            var mappingMetadata = getMappingsResponse.mappings().values().stream().findFirst().get();
            mappingFromServer.set(mappingMetadata.getSourceAsMap());
            updateTemplate(restHighLevelClient, mappingFromServer.get(), type);
            return response;
        }).getOrElseGet(ex -> fallbackWithExceptionHandling(ex, restHighLevelClient, contextLogger, type, mapping,
                mappingFromServer.get()));
    }

    /**
     * Updated the template if exists for elasticsearch index
     * @param restHighLevelClient The ES Client used to push the mapping.
     * @param mappingFromServer ES mapping
     * @param type Index to which the mapping should be pushed.
     * @param settings Index settings
     * @return Response
     * @throws IOException exception
     */
    public static AcknowledgedResponse updateTemplate(RestHighLevelClient restHighLevelClient,
                                                      Map<String, Object> mappingFromServer,
                                                      ESIndexTypeEnum type,
                                                      Settings settings) throws IOException {
        var indexTemplate = BaseElasticsearchClient.getIndexByType(type) + "_template";
        IndexTemplatesExistRequest indexTemplatesExistRequest =
                new IndexTemplatesExistRequest(indexTemplate);

        var response = new AcknowledgedResponse(false);
        boolean indexTemplateExists = restHighLevelClient.indices().existsTemplate(indexTemplatesExistRequest,
                RequestOptions.DEFAULT);
        if (indexTemplateExists) {
            GetIndexTemplatesRequest getIndexTemplatesRequest = new GetIndexTemplatesRequest(indexTemplate);
            GetIndexTemplatesResponse getTemplatesResponse = restHighLevelClient
                    .indices()
                    .getIndexTemplate(getIndexTemplatesRequest, RequestOptions.DEFAULT);
            if (getTemplatesResponse.getIndexTemplates().size() == 1) {
                var templateFromServer = getTemplatesResponse.getIndexTemplates().get(0);
                PutIndexTemplateRequest putIndexTemplateRequest = new PutIndexTemplateRequest(indexTemplate);
                Settings.Builder settingsBuilder = Settings.builder();
                settingsBuilder.put(templateFromServer.settings());
                if (settings != null) {
                    settingsBuilder.put(settings);
                }
                Settings newSettings = settingsBuilder.build();
                var aliasesFromServer = templateFromServer.aliases()
                        .get(BaseElasticsearchClient
                                .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.READ))
                        .toXContent(XContentFactory.jsonBuilder().startObject(), AliasMetadata.EMPTY_PARAMS)
                        .endObject();
                putIndexTemplateRequest.patterns(templateFromServer.patterns());
                putIndexTemplateRequest.aliases(aliasesFromServer);
                putIndexTemplateRequest.mapping(mappingFromServer);
                putIndexTemplateRequest.settings(newSettings);
                response = restHighLevelClient
                        .indices()
                        .putTemplate(putIndexTemplateRequest, RequestOptions.DEFAULT);
            }
        }
        return response;
    }

    public static void updateTemplate(RestHighLevelClient restHighLevelClient,
                                      Map<String, Object> mappingFromServer,
                                      ESIndexTypeEnum type) throws IOException {
        updateTemplate(restHighLevelClient, mappingFromServer, type, null);
    }

    /**
     * To retry updating mapping in case of total field or nested field limit exceeded issue
     *
     * @param ex                  Exception to be checked if it is limit exceeeded or not
     * @param restHighLevelClient The ES Client used to push the mapping.
     * @param contextLogger       logger
     * @param type                Index to which the mapping should be pushed.
     * @param mapping             The ES Mapping to be pushed.
     * @param mappingFromServer   Mapping fetched from server
     * @return response
     */
    public static AcknowledgedResponse fallbackWithExceptionHandling(Throwable ex,
                                                                     RestHighLevelClient restHighLevelClient,
                                                                     ContextLogger contextLogger,
                                                                     ESIndexTypeEnum type,
                                                                     String mapping,
                                                                     Map<String, Object> mappingFromServer) {

        return Try.of(() -> {

            if (ex.getMessage().contains("Limit of total fields")) {
                contextLogger.debug("Increasing Limit of total fields for index:{}", BaseElasticsearchClient
                        .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.WRITE));
                return updateIndexSettings(restHighLevelClient, getIndexSettings(restHighLevelClient, type) ,type,
                        mappingFromServer, mapping,
                        contextLogger, true);
            } else if (ex.getMessage().contains("Limit of nested fields")) {
                contextLogger.debug("Increasing Limit of nested fields for index:{}", BaseElasticsearchClient
                        .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.WRITE));
                return updateIndexSettings(restHighLevelClient, getIndexSettings(restHighLevelClient, type) ,type,
                        mappingFromServer, mapping,
                        contextLogger, false);
            } else {
                contextLogger.error("Exception thrown when writing Elasticsearch mapping " + mapping, ex);
                throw ex;
            }
        }).getOrElseGet(exc -> {
            String exceptionMessage = exc.getCause() != null ? exc.getCause().getMessage() : ex.getMessage();
            contextLogger.debug("Error when writing elasticsearch mapping: " + exceptionMessage);
            if (exc.getCause() != null && exceptionMessage.contains("The security token included in the "
                    + "request is expired")) {
                contextLogger.error("The security token included in the request is expired. "
                        + "Please refresh your access token.");
                throw new ElasticsearchStatusException("The security token included in the request is expired",
                        RestStatus.fromCode(403), exc.getCause());
            } else {
                contextLogger.error("Exception thrown when writing Elasticsearch mapping " + mapping, exc);
                throw new ElasticsearchInitializationException("Cannot initialize Elasticsearch mappings", exc);
            }
        });
    }

    /**
     * To fetch existing index settings
     * @param restHighLevelClient The ES Client used to fetch and update settings.
     * @param type elasticsearch index type
     * @return get settings response
     * @throws IOException IOException
     */
    private static GetSettingsResponse getIndexSettings(RestHighLevelClient restHighLevelClient, ESIndexTypeEnum type)
            throws IOException {
        GetSettingsRequest getSettingsRequest = new GetSettingsRequest();
        getSettingsRequest.indices(BaseElasticsearchClient
                .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.WRITE));

        return restHighLevelClient.indices().getSettings(getSettingsRequest, RequestOptions.DEFAULT);
    }

    /**
     * To update field limit value in index settings
     * @param restHighLevelClient The ES Client used to fetch and update settings.
     * @param response get settings response
     * @param type elasticsearch index type
     * @param mappingFromServer mappings
     * @param mapping new mapping
     * @param contextLogger logger
     * @param isLimitTotal flag to identify which field limit to update
     * @return response
     */
    public static AcknowledgedResponse updateIndexSettings(RestHighLevelClient restHighLevelClient,
                                                   GetSettingsResponse response,
                                                   ESIndexTypeEnum type,
                                                   Map<String, Object> mappingFromServer,
                                                   String mapping,
                                                   ContextLogger contextLogger,
                                                   boolean isLimitTotal) {
        String settingType;
        AtomicInteger limit = new AtomicInteger();
        int defaultLimit;
        int increaseBy;
        if (isLimitTotal) {
            settingType = "index.mapping.total_fields.limit";
            defaultLimit = 1000;
            increaseBy = 100;
        } else {
            increaseBy = 10;
            defaultLimit = 50;
            settingType = "index.mapping.nested_fields.limit";
        }
        response.getIndexToSettings().values().forEach((ObjectProcedure<? super Settings>) settings ->
                Try.of(() -> {
                    limit.set(settings.getAsInt(settingType, defaultLimit));
                    Settings.Builder settingsBuilder = Settings.builder();
                    settingsBuilder.put(settingType, limit.get() + increaseBy);
                    Settings newSettings = settingsBuilder.build();
                    UpdateSettingsRequest updateSettingsRequest = new UpdateSettingsRequest(newSettings,
                            BaseElasticsearchClient.getIndexAliasByTypeAndAction(type,
                                    ElasticsearchActionType.WRITE));

                    restHighLevelClient.indices().putSettings(updateSettingsRequest,
                            RequestOptions.DEFAULT);
                    return updateTemplate(restHighLevelClient, mappingFromServer, type, newSettings);
                }));
        return makeMappingRequest(type, mapping, restHighLevelClient, contextLogger);
    }

    /**
     * Load files from a directory into a list of Pair of Strings. Left is the file name and Right is the file content
     *
     * @param directoryPath Path to the directory
     * @param contextLogger contextLogger
     * @return {@code Try<List<Pair<String, String>>>}
     */
    public static Try<List<Pair<String, String>>> loadFilesInDirectory(String directoryPath,
                                                                       ContextLogger contextLogger) {
        return Try.of(() -> {
            File jarFile = new File(ElasticsearchUtils.class
                    .getProtectionDomain()
                    .getCodeSource()
                    .getLocation()
                    .getPath());

            List<String> fileNames = new ArrayList<>();
            if (jarFile.isFile()) {  // Run with JAR file
                JarFile jar = new JarFile(jarFile);
                Enumeration<JarEntry> entries = jar.entries(); //gives ALL entries in jar
                while (entries.hasMoreElements()) {
                    String name = entries.nextElement().getName();
                    if (name.startsWith(directoryPath.replaceAll("^/+", "") + "/")
                            && name.endsWith(".json")) { //filter according to the path
                        fileNames.add(name.substring(name.lastIndexOf("/") + 1));
                    }
                }
                jar.close();
            } else {
                try (InputStream resourceStream = ElasticsearchUtils.class
                        .getResourceAsStream(directoryPath)) {
                    fileNames = IOUtils.readLines(resourceStream, Charset.defaultCharset());
                }
            }

            return fileNames
                    .stream()
                    .map(fileName ->
                            Try.of(() -> {
                                String fileContent = IOUtils.toString(
                                        ElasticsearchUtils.class
                                                .getResourceAsStream(directoryPath + "/" + fileName),
                                        Charset.defaultCharset());
                                return Pair.of(fileName, fileContent);
                            }).getOrElseGet(ex -> {
                                contextLogger.error("Exception thrown when loading file "
                                        + fileName, ex);
                                throw new ElasticsearchInitializationException(
                                        "Cannot load Elasticsearch schemas or mappings");
                            })
                    )
                    .collect(Collectors.toList());
        });
    }

    /**
     * This will remove the prefix like PN_ext_subTypeNAme from custom attributes provided in queryObject
     * from the provided source from search response
     * Case 1: "e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_subTypeA_ext_CustAttrInt": "12345"
     * Case 2: "ext_TLID_subTypeA#ext_TLID_CustAttrInt": "12345"
     * Case 3: "ext_TLID_subTypeA#standardAttributeFromCustomTypeDef": "12345"
     * @param source source String from search response
     * @return modified source string
     */
    public static String revertCustomAttributeSubstitution(String source) {
        /***
         * Regex Explanation(Goal is to match the custom attribute field and not any value):
         * a. "          This is one of the differentiators which allows us to judge a "key" vs a "value"
         *               from the Opensearch response - goal being not to redact anything from the value.
         * b. (?:\w|-)+  Matches the PN_Subtype for Traditional SubType Queries or Subtype for Gen 2.
         * c. [_#]{1}    Matches separator preceeding the custom attribute.
         * d. (ext_)*    Custom attribute can start with a ext_ or
         *               can also not(see case 3 - std attribute under custom typedef in Gen 2)
         * e. [\w-]+     The actual attribute name.
         * f. \"         This is one of the differentiators which allows us to judge a "key" vs a "value"
         *               from the Opensearch response - goal being not to redact anything from the value.
         * g. \s*:       The colon at the end is VERY IMPORTANT to differentiate a key from a value in
         *               the opensearch response. (Again, we don't want to touch the value of a field)
         * */
        String regex = "\"((?:\\w|-)+[_#]{1})((ext_)*[\\w-]+)\"\\s*:";
        Pattern pattern = Pattern.compile(regex);
        Matcher matcher = pattern.matcher(source);
        while (matcher.find()) {
            String matchedFieldName = matcher.group();
            int indexOfCustomAttribute = getIndexOfCustomAttribute(matchedFieldName);
            if (indexOfCustomAttribute != -1) {
                source = source.replace(matchedFieldName,"\"" + matchedFieldName
                        .substring(indexOfCustomAttribute));
            }
        }
        return source;
    }

    private static int getIndexOfCustomAttribute(String matchedField) {
        /***
         * At the time of implementation:
         * MDM allows only for ^[a-zA-Z0-9_]*$ regex in objectType/attribute names.
         * So we can be fairly certain to depend on # to be our seperator.
         */
        if (matchedField.contains("#")) {
            return matchedField.lastIndexOf("#") + 1;
        }
        return matchedField.lastIndexOf("ext_");
    }

    private static String getLastDotAndFollowingTokenFromQuery(String query) {
        /***
         * QsQ, Nested, Aggregation, Sorting allow a trailing .keyword or .normalized to be sent.
         * But in this regex we want to capture the last "field" or "attribute" that is:
         * a. Prefixed by a Dot (.)
         * b. And may or may not be suffixed with a keyword/normalized.
         * c. And delimiters at : or ".
         *
         * For example:
         * Input is: app:baseType.ext_TL_customTypeDef.standardTypeDef.zipCode:
         * Output is: .zipCode:
         *
         * Input is: app:baseType.ext_TL_customTypeDef.standardTypeDef.zipCode.keyword:
         * Output is: .zipCode.keyword:
         *
         * Input is: app:baseType.ext_TL_customTypeDef.standardTypeDef.zipCode.normalized:
         * Output is: .zipCode.normalized:
         *
         */
        String regex = "\\.{1}(?!keyword|normalized)[\\d\\w]+(\\.keyword|\\.normalized)?[:\"\\s]*($)?";
        Pattern pattern = Pattern.compile(regex);
        Matcher matcher = pattern.matcher(query);

        String lastMatch = null;
        while (matcher.find()) {
            lastMatch = matcher.group();
        }

        return lastMatch.substring(1, lastMatch.length());

    }

    /**
     * isProviderNameSet = false:
     *     Adds PN_ext_subTYpe_ prefix to leaf custom attribute provided in queryObject
     * OR
     *
     * isProviderNameSet = true:
     *     Adds ext_TLID_subTypeName# prefix to leaf custom attribute in queryObject
     *
     * @param logger The logger to record any errors or important information.
     * @param customAttributeRegex When a regex, include-exclude currently sends a *
     *                             While QsQ/Nested sends \\* instead.
     * @param  pnToSubstitute PN to substitute
     * @param  subTypeNameToSubstitute subType to substitute
     * @param  query query
     * @param  isRegexSupported Traditional Subtype Queries allows for regexed subtype searches,
     *                          for all parts of the query other than sorting/aggregation.
     * @param  isProviderNameSet Identifies a Gen1 vs Gen2 attribute.
     * @return updatedQuery Query content after its transformed to include PN+Sub for custom attr.
     * @throws BadRequestException If there is an internal server error.
     */
    public static String performCommonCustomAttributeSubstitution(ContextLogger logger,
                                                                  String customAttributeRegex,
                                                                  String pnToSubstitute,
                                                                  String subTypeNameToSubstitute,
                                                                  String query,
                                                                  Boolean isRegexSupported,
                                                                  Boolean isProviderNameSet)
            throws BadRequestException {

        logger.debug("OS_SUBTYPE: Query - Before Substitution {}", query);
        Pattern pattern = Pattern.compile(customAttributeRegex);
        Matcher matcher = pattern.matcher(query);

        while (matcher.find()) {
            /***
             * The regex for Traditional custom attributes differ from Gen 2 custom attributes.
             * When subTypeNameToSubstitute is QUERY_ALL_REGEX -> We set isProviderNameSet to true(defaulting to Gen2)
             * Which means we are throwing this error below only for Gen 2 custom attributes.
             * Not for Traditional custom attributes.
             */
            if (!isRegexSupported
                    && subTypeNameToSubstitute.equals(QUERY_ALL_REGEX)) {
                throw new BadRequestException("A single valid subtype is expected to be specified"
                        + " when a custom attribute is part of sorting or aggregation query.");
            }
            String matchedString = matcher.group();

            if (isProviderNameSet) {
                String leafFieldWithoutPrefixDot =
                        getLastDotAndFollowingTokenFromQuery(matchedString);

                String leafFieldWithSubTypeWithoutPrefixDot = subTypeNameToSubstitute
                        .replace("\"", "")
                        + "#"
                        + leafFieldWithoutPrefixDot;

                String pathBeforeLeafWithSuffixDot = matchedString
                        .substring(0, matchedString
                                .lastIndexOf(leafFieldWithoutPrefixDot));

                query = query.replace(matchedString,
                        pathBeforeLeafWithSuffixDot
                                + leafFieldWithSubTypeWithoutPrefixDot);
            } else {
                String prefixDotRemovedMatch = matchedString.substring(1);
                //Traditional subtype
                String attributeToSubstitute = pnToSubstitute
                        + "_"
                        + subTypeNameToSubstitute
                        .replace("\"", "")
                        + "_"
                        + prefixDotRemovedMatch;

                /***
                 * The query.replace is done on 'matchedString' (not on prefixDotRemovedMatch), since
                 * the dot (.) at start of 'matchedString' protects us from scenario where we'd have
                 * ext_custAttr:34 OR ext_custAttr:35 in Query String Query.
                 */
                query = query.replace(matchedString, "." + attributeToSubstitute);
            }
        }

        logger.debug("OS_SUBTYPE: Query - After Substitution {}", query);
        return query;
    }

    /**
     * It searches for subType field and its in queryStringQuery and returns appropriate value based on conditions
     *
     * @param queryObject queryObject
     * @return subType value
     * @throws BadRequestException if invalid combinations of subType passed
     */
    public static String getSubTypeNameFromQueryStringQuery(QueryObject queryObject) throws BadRequestException {
        String queryStringQuery;
        if (queryObject.getQuery() != null) {
            queryStringQuery = queryObject.getQuery().getQueryStringQuery();
        } else {
            queryStringQuery = queryObject.getQueryStringQuery();
        }
        if (!StringUtils.isEmpty(queryStringQuery)) {
            String findSubtypeRegex = "(subType){1}[\\s]*(:){1}[\\s]*[-\\d\\w()\\\"]+[\\s]*";
            Pattern pattern = Pattern.compile(findSubtypeRegex);
            Matcher matcher = pattern.matcher(queryStringQuery);
            String finalSubtypeValue = null;
            while (matcher.find()) {
                String matchedValue = matcher.group();
                if (StringUtils.isNotEmpty(matchedValue) && !matchedValue.contains(":")) {
                    return QUERY_ALL_REGEX;
                }
                String subTypeValue = matcher.group().split(":")[1];

                //A. Handle Explicit Error Conditions.
                if (subTypeValue == null) {
                    //Something went wrong, value of subType shouldn't be null here.
                    throw new BadRequestException("Please provide a valid value for subType against which the "
                            + "search should be performed");
                } else if (subTypeValue.trim().startsWith("(")) {
                    //this operation is currently not supported.
                    throw new BadRequestException("This format of querying is not currently supported for subType. "
                            + "The correct usage would be - subType: ext_testSubtype");
                }

                /***
                 * B. MULTIPLE SUBTYPE SUPPORT:
                 * If in this iteration finalSubtypeValue is not null, that means
                 * it was assigned a value in last iteration.
                 * And matchedValue has matched for second time - indicating multiple
                 * subtype clauses.
                 */
                if (finalSubtypeValue != null) {
                    return QUERY_ALL_REGEX;
                }
                finalSubtypeValue = subTypeValue.trim();
            }

            if (finalSubtypeValue != null) {
                /***
                 *  C. SINGLE SUBTYPE SUPPORT:
                 *  Handle Single Valid Subtype Scenario (this includes explicit null query -
                 *     which invokes mustnot)
                 *     finalSubtypeValue can contain "", null, "null", "ext_validSubtype".
                 *     null means the Java null - similar meaning as non-existent.
                 *     "null" means if app team has a valid subtype named null.
                 *     "ext_someSubtype" is a valid string subtype the app team has configured.
                 */
                if (finalSubtypeValue.equals("\"\"")) {
                    return QUERY_ALL_REGEX;
                } else if (finalSubtypeValue.equalsIgnoreCase("null")) {
                    return QUERY_ALL_REGEX;
                }


                return finalSubtypeValue.replace("\"", "");
            } else {
                /***
                 * D. NON-EXISTENT SUBTYPE SUPPORT:
                 * We return regex * for non existent subtype, since user might need both
                 * base and subtyped documents.
                 */
                return QUERY_ALL_REGEX;
            }
        }
        return QUERY_ALL_REGEX;
    }
}
