package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResult;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultImp;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.commons.lang3.StringUtils.isEmpty;

/**
 * This class is a implementation of TLS3ClientRx interface
 */
public class TLS3ClientRxImpl extends BaseS3Client implements TLS3ClientRx {
    ElasticsearchClientRx elasticsearchClientRx;
    S3ClientRx s3ClientRx;
    ContextLogger contextLogger;
    private final S3ClientRxImplHelper s3ClientRxImplHelper;
    private final AwsClientConfiguration awsClientConfiguration;

    /**
     * Construct object for TLS3ClientRxImpl
     * @param elasticsearchClientRx elasticsearchClientRx
     * @param s3ClientRx s3ClientRx
     * @param contextLogger contextLogger
     * @param vertx                   Vertx instance
     * @param headers                 event headers
     * @param clientConfig            {@link AwsClientConfiguration}
     * @param s3Client                Aws S3 client
     * @param s3AsyncClient           Aws S3 async client
     * @param worldviewMetricRegistry S3 Metric Registry
     * @param clientSchemaManager         ClientSchemaManager instance to validate modeled objects against
     *                                the provided schema
     * @param solutionClient          The solutionClientRx to get the solutionId
     * @param redisClient             The redisClient to fetch the schemas, modes and business rules from Redis
     * @param eventClientRx           The eventClientRx to fetch schemas, models and business rules from MDM
     * @param messageClientRx         messageClientRx
     * @param wvFactGenerationConfig  Wv Fact Generation Config
     * @param wvAccessControls        The access control parameters
     * @param moduleContext           moduleContext
     * @param cacheAdapter            cacheAdapter
     * @param s3ClientOwner           s3ClientOwner
     * @param dnpContextRx            dnpContextRx
     */
    public TLS3ClientRxImpl(ElasticsearchClientRx elasticsearchClientRx,
                            S3ClientRx s3ClientRx,
                            ContextLogger contextLogger,
                            Vertx vertx,
                            DnpHeaderData headers,
                            AwsClientConfiguration clientConfig,
                            S3Client s3Client,
                            S3AsyncClient s3AsyncClient,
                            WorldviewMetricRegistry worldviewMetricRegistry,
                            ClientSchemaManager clientSchemaManager,
                            SolutionClient solutionClient,
                            RedisClient redisClient,
                            EventClientRx eventClientRx,
                            MessageClientRx messageClientRx,
                            WvFactGenerationConfig wvFactGenerationConfig,
                            WvAccessControls wvAccessControls,
                            ModuleContext moduleContext,
                            S3ClientRxCacheAdapter cacheAdapter,
                            S3ClientOwner s3ClientOwner,
                            DnpContextRx dnpContextRx) {
        super(vertx, headers, s3Client, s3AsyncClient, clientConfig, contextLogger, clientSchemaManager,
                worldviewMetricRegistry, messageClientRx, redisClient, solutionClient, wvFactGenerationConfig,
                wvAccessControls, moduleContext, eventClientRx, cacheAdapter, s3ClientOwner, dnpContextRx);
        this.awsClientConfiguration = clientConfig;
        this.elasticsearchClientRx = elasticsearchClientRx;
        this.s3ClientRx = s3ClientRx;
        this.contextLogger = contextLogger;
        s3ClientRxImplHelper = new S3ClientRxImplHelper(s3ClientRx);
    }

    /**
     * Create a new TLS3ClientRx based on this client but with a different DNP context.
     *
     * @param elasticsearchClientRx - New TL ES client
     * @param s3ClientRx            - New TL S3 client
     * @param headers               - New headers
     * @param logger                - New logger
     * @return New TLS3ClientRx
     */
    public TLS3ClientRx clone(ElasticsearchClientRx elasticsearchClientRx,
                              S3ClientRx s3ClientRx,
                              Headers headers,
                              ContextLogger logger) {
        return new TLS3ClientRxBuilder()
                .withElasticsearchClientRx(elasticsearchClientRx)
                .withS3Client(s3Client)
                .withS3ClientRx(s3ClientRx)
                .withS3AsyncClient(s3AsyncClient)
                .withContextLogger(logger)
                .withVertx(vertx)
                .withDnpHeaderData(DnpHeaderDataAdapter.from(headers.event()))
                .withAwsClientConfiguration(awsClientConfiguration)
                .withSchemaValidator(clientSchemaManager)
                .build();
    }

    @Override
    public Single<WriteResult> upsert(S3TypeEnum s3TypeEnum,
                                      ESIndexTypeEnum esIndexTypeEnum,
                                      String keyRelative,
                                      JsonObject jsonObject,
                                      S3Options s3Options) {
        S3Utils.generateDefaultIdIfIdNotPresent(jsonObject, s3TypeEnum, keyRelative);
        String id = jsonObject.getString(ID);
        contextLogger.debug("Upsert request payload: {}", jsonObject.toString());
        return upsertModeledObjectTLS3(s3TypeEnum, keyRelative, jsonObject, s3Options,
                        elasticsearchClientRx, esIndexTypeEnum)
                .map(putObjectResponse -> new TLS3WriteResultEntryImpl(
                        id, putObjectResponse.eTag(), putObjectResponse.versionId()))
                .map(entry -> new TLS3WriteResultImp(Lists.newArrayList(entry)));
    }

    /**
     * Creates or Replaces the modeled JSON object in Amazon S3 and opensearch under the specified s3Type/indexType
     * and keyRelative.
     *
     * @param s3TypeEnum            S3 bucket type
     * @param keyRelative           message specific suffix string to be appended to keyPrefix
     * @param jsonObject            The input object containing both metadata and data to be uploaded to Amazon S3/OS.
     * @param s3Options             The {@link S3Options} object built using the {@link S3Options.Builder}
     *                              containing optional information
     * @param elasticsearchClientRx elasticsearchClientRx
     * @param esIndexTypeEnum       esIndexTypeEnum
     * @return A Single {@link PutObjectResponse} object containing the information returned by Amazon S3 for the newly
     *         created object.
     */
    Single<PutObjectResponse> upsertModeledObjectTLS3(S3TypeEnum s3TypeEnum,
                                                      String keyRelative,
                                                      JsonObject jsonObject,
                                                      S3Options s3Options,
                                                      ElasticsearchClientRx elasticsearchClientRx,
                                                      ESIndexTypeEnum esIndexTypeEnum) {

        contextLogger.debug("Invoked upsertModeledObject on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        if (isEmpty(keyRelative)) {
            return Single.error(emptyKeyRelativeException());
        }

        AtomicReference<String> cacheKeyForOptimisticLocking = new AtomicReference<>("");
        /***
         * For S3_OPTIMISTIC_LOCKING:
         * Acquire the lock before fetching metadata to ensure that another transaction doesn't
         * update the object in the window between our metadata fetch and memcache lock acquire.
         */
        Single<PutObjectResponse> action = lockEntryInMemcacheForOptimisticLocking(s3Options,
                s3TypeEnum,
                keyRelative,
                cacheKeyForOptimisticLocking)
                .andThen(Single.defer(() -> upsertModeledObjectHelper(s3TypeEnum, keyRelative, jsonObject, s3Options,
                        elasticsearchClientRx, esIndexTypeEnum)))
                .delay(OPTIMISTIC_LOCK_INVALIDATION_DELAY_MS, TimeUnit.MILLISECONDS)
                .doFinally(() -> {
                    if (s3Options != null
                            && s3Options.getEnableOptimisticLocking()) {
                        invalidateCacheKey(cacheKeyForOptimisticLocking.get())
                                .subscribeOn(Schedulers.io())
                                .subscribe();
                    }
                });
        return wrapInMetricsSingle(action, S3MetricsEnum.UPSERT_MODELED_OBJECT);
    }

    /**
     * Helper method for update modeled object.
     *
     * @param s3TypeEnum s3TypeEnum
     * @param keyRelative keyRelative
     * @param jsonObject jsonObject
     * @param s3Options s3Options
     * @return jsonObject
     */
    private Single<PutObjectResponse> upsertModeledObjectHelper(S3TypeEnum s3TypeEnum, String keyRelative,
                                                                JsonObject jsonObject, S3Options s3Options,
                                                                ElasticsearchClientRx elasticsearchClientRx,
                                                                ESIndexTypeEnum esIndexTypeEnum) {
        return doesObjectExistInternal(s3TypeEnum, keyRelative)
                .flatMap(exists -> {
                    if (exists) {
                        return getObjectMetadata(s3TypeEnum, keyRelative)
                                .map(metadata -> {
                                    boolean hasAccess = hasAccess(keyRelative, true, metadata, true);
                                    if (!hasAccess) {
                                        throw accessDeniedException();
                                    }
                                    String schemaId = getSchemaIdFromJsonObject(jsonObject);
                                    int schemaVersion = getSchemaVersionFromJsonObject(jsonObject);
                                    isValidSchemaIdAndVersionForUpdate(schemaId, schemaVersion, metadata);
                                    if (s3Options != null
                                            && s3Options.getEnableOptimisticLocking()) {
                                        return validateDataVersionForOptimisticLocking(keyRelative, jsonObject,
                                                metadata);
                                    }
                                    return metadata;
                                })
                                .flatMap(metadata -> getModeledObjectInternal(s3TypeEnum, keyRelative))
                                .flatMap(objectFromStore -> upsertModeledObjectInternal(s3TypeEnum, keyRelative,
                                        jsonObject, s3Options, elasticsearchClientRx, esIndexTypeEnum,
                                        objectFromStore, true));
                    } else {
                        s3FileToBeCheckedOnOldPath.remove(keyRelative);
                        initializeDataVersionForCreate(jsonObject, s3Options);
                        return upsertModeledObjectInternal(s3TypeEnum, keyRelative,
                                jsonObject, s3Options, elasticsearchClientRx, esIndexTypeEnum, null, false);
                    }
                });
    }

    private Single<PutObjectResponse> upsertModeledObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative,
                                                                  JsonObject jsonObject, S3Options s3Options,
                                                                  ElasticsearchClientRx elasticsearchClientRx,
                                                                  ESIndexTypeEnum esIndexTypeEnum,
                                                                  JsonObject objectFromStore,
                                                                  Boolean isUpdate) {
        return Single.just(jsonObject)
                .flatMap(jsonObject1 -> {
                    Boolean isDocument = false; //schema lookup for isDocument

                    //#3 check for the document details present
                    AtomicReference<String> schemaId = new AtomicReference<>(getSchemaIdFromJsonObject(jsonObject));
                    int schemaVersion = getSchemaVersionFromJsonObject(jsonObject);

                    Schema schema = clientSchemaManager.getSchema(schemaId.get(), schemaVersion).orElse(null);
                    contextLogger.debug("s3AccessControl: schemaId: {}, schemaVersion: {}", schemaId,
                            schemaVersion);
                    if (Objects.nonNull(schema) && Objects.nonNull(schema.getSchemaNode())
                            && schema.getSchemaNode().get("isDocument") != null) {
                        isDocument = schema.getSchemaNode().get("isDocument").asBoolean();
                    }
                    //Point 2 check document details presence in schema
                    if (isDocument) {
                        if (!ESIndexTypeEnum.MUTABLE.equals(esIndexTypeEnum)) {
                            throw new BadRequestException("Persisting document type object is not supported for"
                                    + " non-mutable index types.");
                        }
                        String status = null;
                        String s3ObjectReferenceAlreadySaved = null;
                        JsonObject data = null;
                        JsonObject documentDetails = null;
                        String contentIndexStatus = null;
                        String document = null;
                        if (Objects.nonNull(objectFromStore)) {
                            data = objectFromStore.getJsonObject("data");
                            documentDetails = data != null ? data.getJsonObject("documentDetails") : null;
                            contentIndexStatus = documentDetails != null
                                    ? documentDetails.getString("contentIndexStatus") : null;
                            document = documentDetails != null ? documentDetails.getString("document") : null;
                        }

                        if (Objects.nonNull(objectFromStore) && Objects.nonNull(data)
                                && Objects.nonNull(documentDetails) && Objects.nonNull(contentIndexStatus)
                                && Objects.nonNull(document)) {

                            status = objectFromStore.getJsonObject("data").getJsonObject("documentDetails")
                                    .getString("contentIndexStatus");
                            s3ObjectReferenceAlreadySaved = JsonObject.fromJson(objectFromStore.getJsonObject("data")
                                    .getJsonObject("documentDetails")
                                    .getString("document")).get().getString("s3FileReference");
                        }

                        JsonObject jsonDocument = JsonObject.fromJson(jsonObject.getJsonObject("data")
                                .getJsonObject("documentDetails")
                                .getString("document")).get();

                        String s3ObjectReferenceInRequest = jsonDocument.getString("s3FileReference");
                        String contentIndexStatusInRequest = jsonObject.getJsonObject("data")
                                .getJsonObject("documentDetails")
                                .getString("contentIndexStatus");

                        boolean isFailedStatus = "FAILED".equals(status);
                        boolean isCompletedStatus = "COMPLETED".equals(status);
                        boolean isInProgressStatus = "IN_PROGRESS".equals(status);
                        boolean isSameS3ObjectReference = Objects.equals(s3ObjectReferenceInRequest,
                                s3ObjectReferenceAlreadySaved);
                        boolean isInProgressStatusInRequest = "IN_PROGRESS".equals(contentIndexStatusInRequest);

                        // Check for not-null condition
                        boolean isS3ObjectReferenceNotNull = s3ObjectReferenceInRequest != null
                                && s3ObjectReferenceAlreadySaved != null;


                        contextLogger.debug("upsertModeledObjectInternal status {} "
                                        + " s3ObjectReferenceAlreadySaved {},  s3ObjectReferenceInRequest {}, "
                                        + "contentIndexStatusInRequest: {}", status,
                                s3ObjectReferenceAlreadySaved, s3ObjectReferenceInRequest, contentIndexStatusInRequest);

                        contextLogger.debug("upsertModeledObjectInternal isS3ObjectReferenceNotNull {} "
                                + " isSameS3ObjectReference {},  isCompletedStatus {}, isInProgressStatusInRequest: {}",
                                isS3ObjectReferenceNotNull, isSameS3ObjectReference, isCompletedStatus,
                                isInProgressStatusInRequest);
                        //Point 4 existing object for update and none for create
                        if (Objects.isNull(objectFromStore)
                                || (isS3ObjectReferenceNotNull && isSameS3ObjectReference && isFailedStatus)
                                || (isS3ObjectReferenceNotNull && isSameS3ObjectReference && isCompletedStatus
                                        && isInProgressStatusInRequest)
                                || (isS3ObjectReferenceNotNull && !isSameS3ObjectReference && (isFailedStatus
                                        || isCompletedStatus))
                                || isInProgressStatus) {
                            //Point 5 update status to IN_PROGRESS
                            jsonObject.getJsonObject("data").getJsonObject("documentDetails")
                                    .put("contentIndexStatus", "IN_PROGRESS");
                            //Point 5 save into s3
                            return putModeledObjectForTLS3(s3TypeEnum, keyRelative, jsonObject, s3Options,
                                    Objects.isNull(objectFromStore) ? new JsonObject() : objectFromStore, isUpdate)
                                    .flatMap(res -> {
                                        jsonObject.put(schemaId.get(), jsonObject.getValue("data"));
                                        jsonObject.remove("data");
                                        contextLogger.debug("Upsert request paylaod for opensearch: {}",
                                                jsonObject.toString());
                                        //Point 6 index into opensearch Also #27 and #30
                                        return indexIntoOpensearch(elasticsearchClientRx, esIndexTypeEnum,
                                                jsonObject, res)
                                                //point 7 decider request
                                                .flatMap(result -> {
                                                    return sendRequestToDeciderHandler(s3TypeEnum,
                                                            s3ObjectReferenceInRequest, keyRelative, res.eTag())
                                                            .andThen(Single.just(result));
                                                });
                                    }).doOnSuccess(success -> {
                                        jsonObject.put("data", jsonObject.getJsonObject(schemaId.get()));
                                        jsonObject.remove(schemaId.get());
                                        contextLogger.debug("Request successfully "
                                                + "executed: {}", jsonObject.toString());
                                    }).doOnError(err -> contextLogger.error("Error while inserting data"
                                            + " into s3 for tls3upsert ", err));
                        } else if (isS3ObjectReferenceNotNull && isSameS3ObjectReference && isCompletedStatus) {
                            String searchTermsKey = s3ObjectReferenceInRequest + ".terms";

                            //Point 25 save modeled object
                            return putModeledObjectForTLS3(s3TypeEnum, keyRelative, jsonObject, s3Options,
                                    objectFromStore, isUpdate)
                                    .flatMap(res -> {
                                        jsonObject.put(schemaId.get(), jsonObject.getValue("data"));
                                        jsonObject.remove("data");

                                        contextLogger.debug("Calling getSearchTermsFromS3 for keyrelative: {}",
                                                searchTermsKey);

                                        //Point 26 read s3 search terms file
                                        return getSearchTermsFromS3(S3TypeEnum.STATIC, searchTermsKey)
                                                .flatMapSingle(searchTerms -> {
                                                    //Point 27 merge paylaod with searchTerms
                                                    jsonObject.getJsonObject(schemaId.get())
                                                            .getJsonObject("documentDetails")
                                                            .put("extractedTerms", searchTerms);
                                                    contextLogger.debug("Upsert request payload for OpenSearch: {}",
                                                            jsonObject);
                                                    //Point 28 index into opensearch
                                                    return indexIntoOpensearch(elasticsearchClientRx,
                                                            esIndexTypeEnum, jsonObject, res)
                                                            .doOnSuccess(success -> {
                                                                jsonObject.getJsonObject(schemaId.get())
                                                                        .getJsonObject("documentDetails")
                                                                        .remove("extractedTerms");
                                                                jsonObject.put("data", jsonObject
                                                                        .getJsonObject(schemaId.get()));
                                                                jsonObject.remove(schemaId.get());
                                                                contextLogger.debug("Request successfully "
                                                                        + "executed: {}", jsonObject.toString());
                                                            })
                                                            .doOnError(err -> contextLogger.error("Error "
                                                                    + "while executing documentType request ", err));
                                                })
                                                .ignoreElement()
                                                .toSingleDefault(res);
                                    }).doOnError(err -> contextLogger.error("Error while inserting data"
                                            + " into s3 for tls3upsert", err));
                        } else {
                            //Point 30
                            return putModeledObjectForTLS3(s3TypeEnum, keyRelative, jsonObject, s3Options,
                                    objectFromStore, isUpdate)
                                    .flatMap(res -> {
                                        schemaId.set(jsonObject.getString("schemaId"));
                                        jsonObject.put(schemaId.get(), jsonObject.getValue("data"));
                                        jsonObject.remove("data");
                                        contextLogger.debug("Upsert request paylaod for opensearch: {}",
                                                jsonObject.toString());
                                        //Point 31
                                        return indexIntoOpensearch(elasticsearchClientRx, esIndexTypeEnum,
                                                jsonObject, res)
                                                .doOnSuccess(success -> {
                                                    jsonObject.put("data", jsonObject.getJsonObject(schemaId.get()));
                                                    jsonObject.remove(schemaId.get());
                                                    contextLogger.debug("Request successfully "
                                                            + "executed: {}", jsonObject.toString());
                                                })
                                                .doOnError(err -> contextLogger.error("Error "
                                                        + "while executing request", err));

                                    }).doOnError(err -> contextLogger.error("Error while inserting data"
                                            + " into s3 for tls3upsert", err));
                        }
                    } else {
                        return putModeledObjectForTLS3(s3TypeEnum, keyRelative, jsonObject, s3Options,
                                Objects.isNull(objectFromStore) ? new JsonObject() : objectFromStore, isUpdate)
                                .flatMap(res -> {
                                    schemaId.set(jsonObject.getString("schemaId"));
                                    jsonObject.put(schemaId.get(), jsonObject.getValue("data"));
                                    jsonObject.remove("data");
                                    contextLogger.debug("Upsert request paylaod for opensearch: {}",
                                            jsonObject.toString());
                                    return indexIntoOpensearch(elasticsearchClientRx, esIndexTypeEnum, jsonObject, res)
                                            .doOnSuccess(success -> {
                                                jsonObject.put("data", jsonObject.getJsonObject(schemaId.get()));
                                                jsonObject.remove(schemaId.get());
                                                contextLogger.debug("Request successfully "
                                                        + "executed: {}", jsonObject.toString());
                                            })
                                            .doOnError(err -> contextLogger.error("Error "
                                                    + "while executing request ", err));
                                }).doOnError(err -> contextLogger.error("Error while inserting data into"
                                        + " s3 for tls3upsert", err));
                    }
                }).doOnError(err -> contextLogger.error("Error while inserting data into s3 for "
                        + "tls3upsert", err));
    }

    /**
     * Descriptiopm
     * @param s3TypeEnum s3TypeEnum
     * @param keyRelative keyRelative
     * @param jsonObject jsonObject
     * @param s3Options s3Options
     * @param objectFromStore objectFromStore
     * @param isUpdate isUpdate
     * @return PutObjectResponse
     */
    public Single<PutObjectResponse> putModeledObjectForTLS3(S3TypeEnum s3TypeEnum, String keyRelative,
                                                             JsonObject jsonObject, S3Options s3Options,
                                                             JsonObject objectFromStore,
                                                             Boolean isUpdate) {
        String s3ETag = s3Options != null ? s3Options.getETag() : null;
        return Single.just(jsonObject)
                .flatMap(obj -> authorizeByS3ClientOwner(jsonObject, objectFromStore,
                        WorldviewWorkflowHelper.S3WriteOperation.UPDATE, keyRelative)
                        .flatMap(authorizedJsonObject -> {
                            //#5 save data into s3
                            return putModeledObjectInternal(s3TypeEnum, keyRelative, jsonObject,
                                    isUpdate, objectFromStore, s3ETag);
                        }));
    }

    /**
     * Build an instance of S3ClientRx based on populated builder object.
     *
     * @param builder the TLS3ClientRxBuilder
     * @return TLS3ClientRx
     * @throws IllegalStateException if builder is not ready
     */
    public static TLS3ClientRx build(TLS3ClientRxBuilder builder) {
        if (!builder.isReady()) {
            throw new IllegalStateException(
                    "Cannot build S3ClientRxImpl, Builder incompletely populated:" + builder.toString());
        }
        return new TLS3ClientRxImpl(
                builder.getElasticsearchClientRx(),
                builder.getS3ClientRx(),
                builder.getContextLogger(),
                builder.getVertx(),
                builder.getDnpHeaderData(),
                builder.getAwsClientConfiguration(),
                builder.getS3Client(),
                builder.getS3AsyncClient(),
                builder.getWorldviewMetricRegistry(),
                builder.getClientSchemaManager(),
                builder.getSolutionClient(),
                builder.getRedisClient(),
                builder.getEventClientRx(),
                builder.getMessageClientRx(),
                builder.getWvFactGenerationConfig(),
                builder.getWvAccessControls(),
                builder.getModuleContext(),
                builder.getCacheAdapter(),
                builder.getS3ClientOwnerRx(),
                builder.getDnpContextRx());
    }

    @Override
    public Single<String> createVersionedFileAttachmentJson(String fileName,
                                                            String fileExtension,
                                                            String mimeType,
                                                            String s3FileReference,
                                                            int version,
                                                            long uploadedDateTime,
                                                            String uploadedByUser) {
        return s3ClientRxImplHelper.buildFileAttachmentJson(fileName, fileExtension, mimeType, s3FileReference, version,
                uploadedDateTime, uploadedByUser, S3TypeEnum.STATIC, true);

    }
}
