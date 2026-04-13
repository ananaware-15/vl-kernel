package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.synchronize.Uniqueness;
import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchActionType;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchMappingParsingException;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.ImmutableTriple;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.admin.indices.settings.get.GetSettingsRequest;
import org.opensearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.opensearch.action.support.master.AcknowledgedResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.client.indices.GetIndexTemplatesRequest;
import org.opensearch.client.indices.GetIndexTemplatesResponse;
import org.opensearch.client.indices.GetMappingsRequest;
import org.opensearch.client.indices.PutIndexTemplateRequest;
import org.opensearch.client.indices.PutMappingRequest;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.rest.RestStatus;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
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
import java.util.Iterator;
import java.util.HashSet;
import java.util.Collections;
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
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_23634_STRIP_OFF_NON_INDEXED_FIELDS;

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
     * @param enableStripOffNonIndexedFields           enableStripOffNonIndexedFields
     * @param isVDBMapping           isVDBMapping
     * @return Responses for mapping loading operations {@code List<{@link AcknowledgedResponse}>}
     */
    public static List<AcknowledgedResponse> loadElasticsearchMapping(RestHighLevelClient restHighLevelClient,
                                                                      ContextLogger contextLogger,
                                                                      List<String> newEsMappings,
                                                                      Boolean enableStripOffNonIndexedFields,
                                                                      Boolean isVDBMapping) {
        return newEsMappings.stream()
                .flatMap(mapping -> {
                    Triple<String, String, Pair<Set<Pair<String, Boolean>>, Map<String, String>>> parsedESMapping;
                    if (!mapping.contains("{\"dynamic\": false}")) {
                        parsedESMapping = ElasticsearchUtils
                                .parseESMapping(mapping, contextLogger, enableStripOffNonIndexedFields);
                    } else {
                        parsedESMapping = new ImmutableTriple<>(null, mapping, null);
                    }

                    return Arrays.stream(ESIndexTypeEnum.values())
                            .filter(type -> {
                                if (isVDBMapping) {
                                    // Push to vector index only
                                    return type == ESIndexTypeEnum.VECTOR;
                                } else {
                                    // Push to all except vector index
                                    return type != ESIndexTypeEnum.VECTOR;
                                }
                            })
                            .distinct()
                            .map(type -> makeMappingRequest(
                                    type,
                                    parsedESMapping.getMiddle(),
                                    restHighLevelClient,
                                    contextLogger
                            ));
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
        esMapping.add("{\"dynamic\": \"false\"}");
        return esMapping;
    }

    /**
     * Retrieves the Elasticsearch mapping stored field set for a given schema Id, subTypeName and application name.
     *
     * @param appName       The Name of the application
     * @param baseSchemaId  schemaId sent in the request
     * @param schemaVersion schemaversion in the request
     * @param solutionId    solutionId from the application running on this kernel
     * @param subTypeName   Subtype sent in the request
     * @param contextLogger Instance to log messages
     * @param rcl Redis Client to query SMDM Customization Table
     * @param indexType The index type for which this ES request is being processed.
     * @param restHighLevelClient ES client to later push the mapping to opensearch.
     * @param dnpContextRx dnpContextRx
     * @param clientSchemaManager clientSchemaManager
     * @return a {@code Maybe} object representing the stored field set for the mapping, or an empty
     * @throws Exception exception
     */
    public static Maybe<Set<Pair<String, Boolean>>> getESMappingFieldSet(String appName, String baseSchemaId,
                                                                Integer schemaVersion,
                                                                String subTypeName, String solutionId,
                                                                ContextLogger contextLogger,
                                                                Single<TLRedisClient> rcl,
                                                                ESIndexTypeEnum indexType,
                                                                RestHighLevelClient restHighLevelClient,
                                                                DnpContextRx dnpContextRx,
                                                                ClientSchemaManager clientSchemaManager)
                                                                throws Exception {
        return ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, baseSchemaId,
                        schemaVersion, subTypeName, solutionId,
                        contextLogger, rcl, indexType, restHighLevelClient, dnpContextRx, clientSchemaManager)
                .map(localCacheEntry -> localCacheEntry.getMappingFieldsSet());
    }

    /**
     * Retrieves the Elasticsearch mapping stored field set for a given schema Id, subTypeName and application name.
     * Additionally also provides details about the providerName set for a given subtype in redis.
     *
     * @param appName       The Name of the application
     * @param baseSchemaId  schemaId sent in the request
     * @param schemaVersion schema version of the request.
     * @param solutionId    solutionId from the application running on this kernel
     * @param subTypeName   Subtype sent in the request
     * @param cl Instance to log messages
     * @param rl Redis Client to query SMDM Customization Table
     * @param index The index type for which this ES request is being processed.
     * @param es ES client to later push the mapping to opensearch.
     * @param ctx dnpContextRx
     * @param clientSchemaManager clientSchemaManager
     * @return a {@code Maybe} object representing the stored field set for the mapping, or an empty
     * @throws Exception exception
     */
    public static
            Maybe<ElasticsearchCustomizationCache
            .ElasticsearchCustomizationCacheBundledEntry> getElasticsearchCustomizationCacheEntry(String appName,
                                                                                                  String baseSchemaId,
                                                                                                  Integer schemaVersion,
                                                                                                  String subTypeName,
                                                                                                  String solutionId,
                                                                                                  ContextLogger cl,
                                                                                                  Single<TLRedisClient>
                                                                                                  rl,
                                                                                                  ESIndexTypeEnum index,
                                                                                                  RestHighLevelClient
                                                                                                  es,
                                                                                                  DnpContextRx ctx,
                                                                                                  ClientSchemaManager
                                                                                                  clientSchemaManager)
                                                                                                  throws Exception {

        return ElasticsearchCustomizationCache
                .getElasticsearchCustomizationEntry(appName, baseSchemaId, schemaVersion, subTypeName,
                solutionId, cl, rl, index, es, ctx, clientSchemaManager);
    }

    /**
     * Pushes the OpenSearch mapping for the specific module, ensuring proper locking
     * If the mapping has already been pushed by another instance, it avoids redundant processing.
     *
     * @param dnpContextRx        The DnpContextRx instance for distributed locking and synchronization.
     * @param newEsMappings       The list of OpenSearch mappings to be pushed.
     * @param restHighLevelClient The OpenSearch client used to make the request.
     * @param redisClient         The Redis client used to check for pre-existing success entries.
     * @param contextLogger       The logger used to log execution details.
     * @return An AcknowledgedResponse indicating the success of the operation.
     * @throws InternalServerErrorException If an error occurs during the push or lock acquisition.
     * @throws InterruptedException If the thread is interrupted during the process.
     */
    public static AcknowledgedResponse pushESMappingForModuleWithLock(
            DnpContextRx dnpContextRx,
            Pair<List<String>, List<String>> newEsMappings,
            RestHighLevelClient restHighLevelClient,
            RedisClient redisClient,
            ContextLogger contextLogger) throws InternalServerErrorException, InterruptedException {
        final String uuid = UUID.randomUUID().toString();
        return pushESMappingForModuleWithLock(dnpContextRx, newEsMappings, restHighLevelClient, redisClient, uuid,
                contextLogger);
    }

    protected static AcknowledgedResponse pushESMappingForModuleWithLock(
            DnpContextRx dnpContextRx,
            Pair<List<String>, List<String>> newEsMappings,
            RestHighLevelClient restHighLevelClient,
            RedisClient redisClient,
            String uuid,
            ContextLogger contextLogger) throws InternalServerErrorException, InterruptedException {
        boolean enableStripOffNonIndexedFields = FeatureToggleClient.check(TL_23634_STRIP_OFF_NON_INDEXED_FIELDS, false,
                dnpContextRx) && FeatureToggleClient.check(TL_23634_STRIP_OFF_NON_INDEXED_FIELDS + "_"
                        + dnpContextRx.headers().event().appName(),
                true, dnpContextRx);
        contextLogger.debug("TL-64582 push mapping at startup enableStripOffNonIndexedFields: {}",
                enableStripOffNonIndexedFields);

        final String LOCK_NAME = "push-es-mapping-lock";
        contextLogger.debug("Attempting to push mapping for UUID: {}", uuid);

        // Create a lock-client To get lock at Module and Manifest level
        final var esMappingPushLockClient = dnpContextRx.synchronization().lock(LOCK_NAME,
                EnumSet.of(Uniqueness.MODULE, Uniqueness.MANIFEST));

        String lockKey = generateLockName(dnpContextRx, LOCK_NAME);
        contextLogger.debug("Generated lock key: {} for UUID: {}", lockKey, uuid);

        try {
            return checkRedisForSuccessEntry(redisClient, lockKey, contextLogger)
                    .flatMap(redisResult -> {
                        if ("success".equals(redisResult)) {
                            contextLogger.debug("Mapping already pushed by another pod, skipping further steps "
                                    + "for lock:{} & UUID: {}", lockKey, uuid);
                            return Single.just(new AcknowledgedResponse(true));
                        }
                        // Set lock TTL to 30 mins since mapping and template pushes are separate calls per ES Mapping,
                        // each with an 8-min timeout.
                        return acquireLock(esMappingPushLockClient, lockKey, contextLogger, uuid, 1800000)
                                .flatMap(lockAcquired -> {
                                    if (lockAcquired == null) {
                                        throw new InternalServerErrorException("lockAcquired is null for lock:"
                                                + lockKey + " & UUID:{}" + uuid);
                                    }
                                    return performMappingUpdate(restHighLevelClient, redisClient, newEsMappings,
                                            lockKey, lockAcquired, contextLogger, uuid, enableStripOffNonIndexedFields);
                                });
                    })
                    .blockingGet();
        } catch (Exception e) {
            handleException(e, dnpContextRx, newEsMappings, restHighLevelClient, redisClient, contextLogger, uuid,
                    lockKey);
        }

        return new AcknowledgedResponse(false); // Default fallback response
    }

    protected static String generateLockName(DnpContextRx dnpContextRx, String lockName) {
        ModuleContext moduleContext = ((DnpContextRxImpl) dnpContextRx).getModuleContext();
        return moduleContext.getApplicationName()
                + "." + moduleContext.getManifestId()
                + "." + moduleContext.getModuleName()
                + "." + lockName;
    }

    protected static Single<String> checkRedisForSuccessEntry(RedisClient redisClient, String lockKey,
                                                            ContextLogger contextLogger) {
        return redisClient.rxGetKey(lockKey, contextLogger)
                .doOnSuccess(value -> contextLogger.debug("Redis check result for {}: {}", lockKey,
                        value))
                .onErrorReturnItem(""); // Default to empty string on error
    }

    protected static Single<LockClientRx> acquireLock(LockClientRx esMappingPushLockClient, String actualLockName,
                                                    ContextLogger contextLogger, String uuid, long leaseTime) {
        return esMappingPushLockClient.tryAcquire(0, leaseTime, TimeUnit.MILLISECONDS)
                .doOnSuccess(lock -> {
                    if (lock != null) {
                        contextLogger.debug("Lock acquired with lockName: {}, UUID: {}", actualLockName, uuid);
                    }
                })
                .onErrorResumeNext(error -> {
                    if (error instanceof TimeoutException) {
                        contextLogger.warn("Timeout while acquiring lock with UUID: {}, lockName: {}, Message: {}",
                                uuid, actualLockName, error.getMessage());
                    } else {
                        contextLogger.error("Error acquiring lock with UUID: {}, : Error: {}", uuid,
                                error.getMessage());
                    }
                    return Single.error(error);
                });
    }

    private static Single<AcknowledgedResponse> performMappingUpdate(
            RestHighLevelClient restHighLevelClient,
            RedisClient redisClient,
            Pair<List<String>, List<String>> newEsMappings,
            String lockKey,
            LockClientRx lockAcquired,
            ContextLogger contextLogger,
            String uuid,
            Boolean enableStripOffNonIndexedFields) {
        return Single.fromCallable(() -> {
            try {
                // Load the Elasticsearch mapping
                if (!newEsMappings.getLeft().isEmpty()) {
                    newEsMappings.getLeft().add("{\"dynamic\": false}");
                    loadElasticsearchMapping(restHighLevelClient, contextLogger,
                            newEsMappings.getLeft(), enableStripOffNonIndexedFields, false);
                }
                if (!newEsMappings.getRight().isEmpty()) {
                    newEsMappings.getRight().add("{\"dynamic\": false}");
                    loadElasticsearchMapping(restHighLevelClient, contextLogger,
                            newEsMappings.getRight(), enableStripOffNonIndexedFields, true);
                }

                contextLogger.info("Mapping successfully pushed for lock: {}, UUID: {}",lockKey,  uuid);

                // Set the Redis key with expiry
                // If pod crashed at this point, it's okay to not have redis entry and another instance will push
                // mapping again by acquiring the same lock.
                // Set Redis entry TTL to 30 mins since mapping and template pushes are separate calls per ES Mapping,
                // each with an 8-min timeout.
                redisClient.setKeyWithExpiry(lockKey, 1800, "success", contextLogger)
                        .subscribe(
                            result -> contextLogger.debug("Stored success with lockName: {}", lockKey),
                            (Throwable error) -> contextLogger.debug("Failed to store success for "
                                    + "lockName: {}, Error: {}", lockKey, error.getMessage()));

                // Return the success response
                return new AcknowledgedResponse(true);
            } finally {
                // Ensure lock release in the finally block
                // If pod crashed at this point, lock entry will be removed using TTL
                releaseLock(lockAcquired, lockKey, contextLogger, uuid);
            }
        });
    }


    protected static void releaseLock(LockClientRx lockAcquired, String actualLockName, ContextLogger contextLogger,
                                    String uuid) {
        lockAcquired.release().subscribe(
                () -> contextLogger.debug("Lock released for lock: {}, UUID: {}", actualLockName, uuid),
                err -> contextLogger.error("Error releasing for lock: {}, UUID: {}, Message: {}", actualLockName,
                        uuid, err.getMessage())
        );
    }

    protected static void handleException(
            Exception exception,
            DnpContextRx dnpContextRx,
            Pair<List<String>, List<String>> newEsMappings,
            RestHighLevelClient restHighLevelClient,
            RedisClient redisClient,
            ContextLogger contextLogger,
            String uuid,
            String actualLockName) throws InterruptedException, InternalServerErrorException {
        if (exception.getCause() instanceof TimeoutException) {
            Thread.sleep(3000);
            contextLogger.debug("Retry on TimeoutException while acquiring lock: {}, UUID: {}, Message: {}",
                    actualLockName, uuid, exception.getMessage());
            pushESMappingForModuleWithLock(dnpContextRx, newEsMappings, restHighLevelClient, redisClient, uuid,
                    contextLogger);
        } else {
            contextLogger.error("Error in pushing ES mapping for UUID: {}, Message: {}", uuid, exception.getMessage());
            throw new InternalServerErrorException("Error while pushing ES mapping", exception);
        }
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
        contextLogger.debug("makeMappingRequest for type: {}, mapping:{}", type, mapping);
        AtomicReference<Map<String, Object>> mappingFromServer = new AtomicReference<>(new HashMap<>());
        return Try.of(() -> {
            PutMappingRequest request = new PutMappingRequest(BaseElasticsearchClient
                    .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.WRITE));
            request.source(mapping, XContentType.JSON);
            // Timeout & MasterTimeout are set to 8 mins by considering 5 mins is not enough in case of mapping is
            // too large.
            request.setTimeout(TimeValue.timeValueSeconds(480));
            request.setMasterTimeout(TimeValue.timeValueSeconds(480));
            var response = restHighLevelClient.indices().putMapping(request, RequestOptions.DEFAULT);

            GetMappingsRequest getMappingsRequest = new GetMappingsRequest()
                    .indices(BaseElasticsearchClient
                            .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.WRITE));
            var getMappingsResponse = restHighLevelClient.indices()
                    .getMapping(getMappingsRequest, RequestOptions.DEFAULT);
            var mappingMetadata = getMappingsResponse.mappings().values().stream().findFirst().get();
            mappingFromServer.set(mappingMetadata.getSourceAsMap());
            updateTemplate(restHighLevelClient, mappingFromServer.get(), type, contextLogger);
            return response;
        }).getOrElseGet(ex -> fallbackWithExceptionHandling(ex, restHighLevelClient, contextLogger, type, mapping,
                mappingFromServer.get()));
    }

    /**
     * Updated the template if exists for elasticsearch index.
     *
     * @param type                            Index to which the mapping should be pushed.
     * @param restHighLevelClient             The ES Client used to push the mapping.
     * @param newMappingToPersist             ES mapping - Optional Parameter - if this parameter is not supplied,
     *                                        the method assumes there's no modification to the template mapping
     *                                        and maintains it as it is.
     * @param modificationsToExistingSettings Optional Parameter - if this parameter is supplied,
     *                                        it will add/override existing settings the template currently has
     * @param existingTemplatesInServer       Optional Parameter - If this parameter is not supplied,
     *                                        the method will refetch the templates.
     * @param contextLogger                   contextLogger to capture the logs
     * @return Response
     * @throws IOException exception
     */
    public static AcknowledgedResponse updateTemplate(ESIndexTypeEnum type,
                                                      RestHighLevelClient restHighLevelClient,
                                                      Map<String, Object> newMappingToPersist,
                                                      Settings modificationsToExistingSettings,
                                                      GetIndexTemplatesResponse existingTemplatesInServer,
                                                      ContextLogger contextLogger)
            throws IOException {
        var indexTemplateName = BaseElasticsearchClient.getIndexByType(type) + "_template";
        contextLogger.debug("updateTemplate invoked for type: {}, template: {}, hasNewMapping: {}, "
                        + "hasSettingsOverride: {}, hasCachedTemplateResponse: {}",
                type, indexTemplateName, newMappingToPersist != null,
                modificationsToExistingSettings != null, existingTemplatesInServer != null);
        var response = new AcknowledgedResponse(false);
        GetIndexTemplatesResponse getTemplatesResponse = existingTemplatesInServer;
        if (getTemplatesResponse == null) {
            contextLogger.debug("updateTemplate No cached template response provided for template: {}. Fetching "
                    + "template from OpenSearch using GET template API.", indexTemplateName);
            getTemplatesResponse = getIndexTemplatesFromServer(restHighLevelClient, indexTemplateName, contextLogger);
        } else {
            contextLogger.debug("updateTemplate Using cached template response for template: {} with template "
                            + "count: {}", indexTemplateName, getTemplatesResponse.getIndexTemplates().size());
        }
        if (getTemplatesResponse == null) {
            contextLogger.debug("updateTemplate Template: {} does not exist in OpenSearch. Skipping template "
                            + "update.", indexTemplateName);
            return response;
        }
        contextLogger.debug("updateTemplate Fetched template response for template: {} with template count: {}",
                indexTemplateName, getTemplatesResponse.getIndexTemplates().size());
        if (getTemplatesResponse.getIndexTemplates().size() == 1) {
            var templateFromServer = getTemplatesResponse.getIndexTemplates().get(0);
            contextLogger.debug("updateTemplate Preparing putTemplate request for template: {}. Existing settings "
                            + "count: {}, "
                            + "existing patterns count: {}, existing aliases count: {}, reusingExistingMapping: {}",
                    indexTemplateName, templateFromServer.settings().keySet().size(),
                    templateFromServer.patterns().size(), templateFromServer.aliases().size(),
                    newMappingToPersist == null);
            PutIndexTemplateRequest putIndexTemplateRequest = new PutIndexTemplateRequest(indexTemplateName);
            // MasterTimeout is set to 8 mins by considering 5 mins is not enough in case of mapping is
            // too large.
            putIndexTemplateRequest.masterNodeTimeout(TimeValue.timeValueSeconds(480));

            //A. Settings
            Settings.Builder settingsBuilder = Settings.builder();
            settingsBuilder.put(templateFromServer.settings());
            if (modificationsToExistingSettings != null) {
                settingsBuilder.put(modificationsToExistingSettings);
            }
            Settings newSettings = settingsBuilder.build();
            putIndexTemplateRequest.settings(newSettings);

            //B. Aliases
            var existingAliasesFromServer = templateFromServer.aliases()
                    .get(BaseElasticsearchClient
                            .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.READ))
                    .toXContent(XContentFactory.jsonBuilder().startObject(), AliasMetadata.EMPTY_PARAMS)
                    .endObject();
            putIndexTemplateRequest.aliases(existingAliasesFromServer);

            //C. Patterns
            putIndexTemplateRequest.patterns(templateFromServer.patterns());

            //D. Mappings
            if (newMappingToPersist != null) {
                putIndexTemplateRequest.mapping(newMappingToPersist);
            } else {
                //Else - use existing mapping from the template.
                putIndexTemplateRequest.mapping(templateFromServer.mappings().getSourceAsMap());
            }

            contextLogger.debug("updateTemplate Executing putTemplate for template: {} with master timeout "
                            + "seconds: {}", indexTemplateName, 480);
            response = restHighLevelClient
                    .indices()
                    .putTemplate(putIndexTemplateRequest, RequestOptions.DEFAULT);
            contextLogger.debug("updateTemplate putTemplate completed for template: {} with acknowledged "
                            + "response: {}", indexTemplateName, response.isAcknowledged());
        } else {
            contextLogger.debug("updateTemplate Skipping updateTemplate for template: {} because template count "
                            + "returned was: {}", indexTemplateName, getTemplatesResponse.getIndexTemplates().size());
        }
        return response;
    }

    public static void updateTemplate(RestHighLevelClient restHighLevelClient,
                                      Map<String, Object> mappingFromServer,
                                      ESIndexTypeEnum type,
                                      ContextLogger contextLogger) throws IOException {
        updateTemplate(type, restHighLevelClient, mappingFromServer, null, null, contextLogger);
    }


    static GetIndexTemplatesResponse getIndexTemplatesFromServer(RestHighLevelClient restHighLevelClient,
                                                                 String indexTemplateName,
                                                                 ContextLogger contextLogger) throws IOException {
        GetIndexTemplatesRequest getIndexTemplatesRequest = new GetIndexTemplatesRequest(indexTemplateName);
        contextLogger.debug("getIndexTemplatesFromServer Fetching template from OpenSearch using GET template "
                        + "API for template: {}", indexTemplateName);
        try {
            GetIndexTemplatesResponse response = restHighLevelClient
                    .indices()
                    .getIndexTemplate(getIndexTemplatesRequest, RequestOptions.DEFAULT);
            contextLogger.debug("getIndexTemplatesFromServer GET template API succeeded for template: {} "
                            + "with template count: {}", indexTemplateName, response.getIndexTemplates().size());
            return response;
        } catch (OpenSearchStatusException ex) {
            if (RestStatus.NOT_FOUND.equals(ex.status())) {
                contextLogger.debug("getIndexTemplatesFromServer Template: {} not found in OpenSearch. "
                                + "Returning null response.", indexTemplateName);
                return null;
            }
            contextLogger.error("getIndexTemplatesFromServer GET template API failed for template: {} "
                            + "with status: {}, detailedMessage: {}", indexTemplateName, ex.status(),
                    ex.getDetailedMessage());
            throw ex;
        }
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
                throw new OpenSearchStatusException("The security token included in the request is expired",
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
        response.getIndexToSettings().values().forEach(settings ->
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
                    return updateTemplate(type, restHighLevelClient, mappingFromServer, newSettings, null,
                            contextLogger);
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
                try (JarFile jar = new JarFile(jarFile)) {
                    Enumeration<JarEntry> entries = jar.entries(); //gives ALL entries in jar
                    while (entries.hasMoreElements()) {
                        String name = entries.nextElement().getName();
                        if (name.startsWith(directoryPath.replaceAll("^/+", "") + "/")
                                && name.endsWith(".json")) { //filter according to the path
                            fileNames.add(name.substring(name.lastIndexOf("/") + 1));
                        }
                    }
                }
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

    /**
     * Parses the given Elasticsearch mapping JSON string and extracts relevant ES Mapping details.
     * <p>
     * This method processes the mapping to:
     * <ul>
     *     <li>Extract the schema name.</li>
     *     <li>Identify and store fields with their index/store properties.</li>
     *     <li>Remove fields that are neither indexed nor stored.</li>
     *     <li>Return an updated Elasticsearch mapping JSON with non-indexed/non-stored fields removed.</li>
     * </ul>
     * </p>
     *
     * @param esMapping     The Elasticsearch mapping JSON as a string.
     * @param contextLogger The logger used to capture processing details.
     * @param isStrpOffNonIndxdFld isStrpOffNonIndxdFld
     * @return A {@link Triple} containing:
     *         <ul>
     *             <li>Schema name.</li>
     *             <li>Updated Elasticsearch mapping JSON.</li>
     *             <li>Set of field names with their index/store properties.</li>
     *         </ul>
     */
    public static Triple<String, String,
            Pair<Set<Pair<String, Boolean>>, Map<String, String>>> parseESMapping(String esMapping,
                                                                                  ContextLogger contextLogger,
                                                                                  Boolean isStrpOffNonIndxdFld) {
        try {
            if (esMapping == null || esMapping.isBlank()) {
                throw new ElasticsearchMappingParsingException("ES Mapping input is null or empty");
            }

            ObjectMapper mapper = Json.IMPL.getMapper();
            JsonNode root = mapper.readTree(esMapping);

            if (root == null || !root.has("properties") || !(root.get("properties") instanceof ObjectNode)) {
                throw new ElasticsearchMappingParsingException("Invalid ES Mapping: Missing 'properties' field");
            }

            ObjectNode properties = (ObjectNode) root.get("properties");

            String schemaName = null;
            Set<Pair<String, Boolean>> mappingFields = new HashSet<>();
            Map<String, String> fieldTypes = new HashMap<>();
            Set<String> removedFields = new HashSet<>();

            Iterator<Map.Entry<String, JsonNode>> fieldIterator = properties.fields();

            while (fieldIterator.hasNext()) {
                Map.Entry<String, JsonNode> entry = fieldIterator.next();
                String fieldName = entry.getKey();
                JsonNode fieldProps = entry.getValue();

                if (fieldProps.has("properties")) {
                    schemaName = fieldName;
                    processNestedField(fieldName, fieldProps, mappingFields, fieldTypes,
                            fieldIterator, removedFields, isStrpOffNonIndxdFld);
                } else {
                    // For Top level fields
                    boolean isIndexed = !fieldProps.has("index") || fieldProps.get("index").asBoolean();
                    boolean isStored = fieldProps.has("store") && fieldProps.get("store").asBoolean();
                    String dataType = fieldProps.get("type").asText();

                    if (isStrpOffNonIndxdFld && !isIndexed) {
                        removedFields.add(fieldName);
                        fieldIterator.remove();
                    }

                    if (isIndexed) {
                        fieldTypes.put(fieldName, dataType);
                    }

                    if (isStrpOffNonIndxdFld) {
                        if (isIndexed || isStored) {
                            mappingFields.add(Pair.of(fieldName, true));
                        }
                    } else {
                        mappingFields.add(Pair.of(fieldName, isStored || isIndexed));
                    }
                }
            }

            // Serialize updated JSON back to string
            String updatedEsMapping = mapper.writerWithDefaultPrettyPrinter().writeValueAsString(root);

            contextLogger.debug("parseESMapping schemaName: {}", schemaName);
            contextLogger.debug("parseESMapping Mapping Fields: {}", mappingFields);
            contextLogger.debug("parseESMapping Mapping Fields total: {}", mappingFields.size());
            contextLogger.debug("parseESMapping Updated ES Mapping: {}", updatedEsMapping);

            return Triple.of(schemaName, updatedEsMapping,
                    Pair.of(Collections.unmodifiableSet(mappingFields),
                    Collections.unmodifiableMap(fieldTypes)));
        } catch (JsonProcessingException | ElasticsearchMappingParsingException e) {
            throw new ElasticsearchMappingParsingException("Error while parsing the ES Mapping", e);
        }
    }

    private static void processNestedField(String parentFieldName, JsonNode parentFieldProps,
                                           Set<Pair<String, Boolean>> mappingFields,
                                           Map<String, String> fieldTypes,
                                           Iterator<Map.Entry<String, JsonNode>> parentIterator,
                                           Set<String> removedFields,
                                           Boolean enableStripOffNonIndexedFields) {
        if (!parentFieldProps.has("properties")
                || !(parentFieldProps.get("properties") instanceof ObjectNode)) {
            return;
        }

        ObjectNode nestedProps = (ObjectNode) parentFieldProps.get("properties");
        Iterator<Map.Entry<String, JsonNode>> nestedFieldIterator = nestedProps.fields();

        while (nestedFieldIterator.hasNext()) {
            Map.Entry<String, JsonNode> nestedEntry = nestedFieldIterator.next();
            String nestedFieldName = nestedEntry.getKey();
            JsonNode nestedFieldProps = nestedEntry.getValue();
            String fullFieldName = parentFieldName + "." + nestedFieldName;

            if (nestedFieldProps.has("properties")) {
                processNestedField(fullFieldName, nestedFieldProps, mappingFields, fieldTypes,
                        nestedFieldIterator, removedFields, enableStripOffNonIndexedFields);
            } else {
                boolean isIndexed = !nestedFieldProps.has("index") || nestedFieldProps.get("index").asBoolean();
                boolean isStored = nestedFieldProps.has("store") && nestedFieldProps.get("store").asBoolean();
                String dataType = nestedFieldProps.get("type").asText();

                if (enableStripOffNonIndexedFields && !isIndexed) {
                    removedFields.add(fullFieldName);
                    nestedFieldIterator.remove();
                }

                if (isIndexed) {
                    fieldTypes.put(fullFieldName, dataType);
                }

                if (enableStripOffNonIndexedFields) {
                    if (isIndexed || isStored) {
                        mappingFields.add(Pair.of(fullFieldName, true));
                    }
                } else {
                    mappingFields.add(Pair.of(fullFieldName, isStored || isIndexed));
                }
            }
        }

        // Remove the parent field if all nested fields are removed
        if (nestedProps.isEmpty() && parentIterator != null) {
            parentIterator.remove();
        }
    }

}
