package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.JsonNode;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESApiVersionEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToGetRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToPutRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedUrlParams;
import com.tracelink.dnp.api.context.worldview.s3.result.PutTagsResult;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.common.conditionv1.Data;
import com.tracelink.dnp.pojos.common.conditionv1.WorkflowState;
import com.tracelink.dnp.pojos.opensearchmanager.documentobjecttypedefinitionv1.OpensearchManagerDocumentObjectTypeDefinitionV1;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.WorldviewDocumentObjectProcessor;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.schema.ServerSchemaManager;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import com.tracelink.wv.utils.common.util.schema.ROTProperties;
import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.wv.utils.common.util.schema.RftVersionedFileAttachment;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.rule.validator.FileStatus;
import com.tracelink.wv.utils.util.Guid;
import com.tracelink.wvcache.CacheException;
import com.tracelink.wvcache.rx.datacache.LoadedData;
import com.tracelink.wvcache.rx.impl.MemCacheKey;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import org.elasticsearch.action.DocWriteRequest;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.DeletedObject;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Error;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.Tag;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.BEGIN_STATE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.ROUTE_OWNER_ID;
import static com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils.rollBackTags;
import static com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils.collectFileAttachmentFields;
import static com.tracelink.dnp.sdk.context.worldview.utils.S3Utils.filterPartnerNetworkFieldsFromMetadata;
import static com.tracelink.dnp.sdk.utils.Utils.isValidGUID;
import static org.apache.commons.lang3.StringUtils.isEmpty;

@SuppressWarnings({"unused", "WeakerAccess"})
public class S3ClientRxImpl extends BaseS3Client implements S3ClientRx {

    private static final String PRESIGN_URL_POLICYNAME = "worldview.presignedURLpolicy";
    private static final String HEADER_RESP_CONTENT_LENGTH = "content-length";
    private static final int MAX_BUFFER_SIZE_IN_MB = 64;
    private static final int DEFAULT_BUFFER_SIZE_IN_KB = 16;
    private static final double BUFFER_TO_SIZE_RATIO = 0.5;
    private final PolicyClientRx policyClientRx;
    private final SolutionClient solutionClient;
    private final EventClientRx eventClientRx;
    private final DnpContextRx dnpContextRx;
    private final S3ClientRxCacheAdapter cacheAdapter;
    private static ServerSchemaManager serverSchemaManager;
    private static ObjectMapper objectMapper = Json.IMPL.getMapper();
    private S3ClientOwner s3ClientOwner;
    ExecutorService executorService = Executors.newFixedThreadPool(4);
    private final S3ClientRxImplHelper s3ClientRxImplHelper;

    /**
     * Package-private Constructor. Use S3ClientRxBuilder with build() method
     *
     * @param vertx                   Vertx instance
     * @param headers                 event headers
     * @param clientConfig            {@link AwsClientConfiguration}
     * @param s3Client                Aws S3 client
     * @param s3AsyncClient           Aws S3 async client
     * @param worldviewMetricRegistry S3 Metric Registry
     * @param clientSchemaManager         ClientSchemaManager instance to validate modeled objects against
     *                                   the provided schema
     * @param policyClientRx          The policyClient to use when checking authz policies
     * @param solutionClient          The solutionClientRx to get the solutionId
     * @param redisClient             The redisClient to fetch the schemas, modes and business rules from Redis
     * @param eventClientRx           The eventClientRx to fetch schemas, models and business rules from MDM
     * @param wvFactGenerationConfig  Wv Fact Generation Config
     * @param wvAccessControls        The access control parameters
     * @param contextLogger           context logger {@link ContextLogger}
     */
    S3ClientRxImpl(
            Vertx vertx,
            DnpHeaderData headers,
            AwsClientConfiguration clientConfig,
            S3Client s3Client,
            S3AsyncClient s3AsyncClient,
            WorldviewMetricRegistry worldviewMetricRegistry,
            ClientSchemaManager clientSchemaManager,
            PolicyClientRx policyClientRx,
            SolutionClient solutionClient,
            RedisClient redisClient,
            EventClientRx eventClientRx,
            MessageClientRx messageClientRx,
            WvFactGenerationConfig wvFactGenerationConfig,
            WvAccessControls wvAccessControls,
            ContextLogger contextLogger,
            ModuleContext moduleContext,
            S3ClientRxCacheAdapter cacheAdapter,
            DnpContextRx dnpContextRx,
            S3ClientOwner s3ClientOwner) {
        this(vertx,headers,clientConfig,s3Client,s3AsyncClient,worldviewMetricRegistry,
                clientSchemaManager,policyClientRx,solutionClient,redisClient,
                 eventClientRx,messageClientRx,wvFactGenerationConfig,
                wvAccessControls,contextLogger,moduleContext,cacheAdapter,dnpContextRx);
        this.s3ClientOwner = s3ClientOwner;
    }

    S3ClientRxImpl(
            Vertx vertx,
            DnpHeaderData headers,
            AwsClientConfiguration clientConfig,
            S3Client s3Client,
            S3AsyncClient s3AsyncClient,
            WorldviewMetricRegistry worldviewMetricRegistry,
            ClientSchemaManager clientSchemaManager,
            PolicyClientRx policyClientRx,
            SolutionClient solutionClient,
            RedisClient redisClient,
            EventClientRx eventClientRx,
            MessageClientRx messageClientRx,
            WvFactGenerationConfig wvFactGenerationConfig,
            WvAccessControls wvAccessControls,
            ContextLogger contextLogger,
            ModuleContext moduleContext,
            S3ClientRxCacheAdapter cacheAdapter,
            DnpContextRx dnpContextRx) {
        super(vertx, headers, s3Client, s3AsyncClient, clientConfig, contextLogger, clientSchemaManager,
                worldviewMetricRegistry, messageClientRx, redisClient, solutionClient, wvFactGenerationConfig,
                wvAccessControls, moduleContext, eventClientRx);
        this.policyClientRx = policyClientRx;
        this.solutionClient = solutionClient;
        this.eventClientRx = eventClientRx;
        this.cacheAdapter = cacheAdapter;
        this.dnpContextRx = dnpContextRx;
        this.s3ClientRxImplHelper = new S3ClientRxImplHelper(this);
    }

    /**
     * Use this builder to build an instance of this class.
     *
     * @return the S3ClientRxBuilder instance
     */
    public static S3ClientRxBuilder builder() {
        return new S3ClientRxBuilder();
    }

    /**
     * Build an instance of S3ClientRx based on populated builder object.
     *
     * @param builder the S3ClientRxBuilder
     * @return S3ClientRx
     * @throws IllegalStateException if builder is not ready
     */
    public static S3ClientRx build(S3ClientRxBuilder builder) {
        if (!builder.isReady()) {
            throw new IllegalStateException(
                    "Cannot build S3ClientRxImpl, Builder incompletely populated:" + builder.toString());
        }
        return new S3ClientRxImpl(builder.getVertx(),
                builder.getDnpHeaderData(),
                builder.getAwsClientConfiguration(),
                builder.getS3Client(),
                builder.getS3AsyncClient(),
                builder.getWorldviewMetricRegistry(),
                builder.getClientSchemaManager(),
                builder.getPolicyClientRx(),
                builder.getSolutionClient(),
                builder.getRedisClient(),
                builder.getEventClientRx(),
                builder.getMessageClientRx(),
                builder.getWvFactGenerationConfig(),
                builder.getWvAccessControls(),
                builder.getContextLogger(),
                builder.getModuleContext(),
                builder.getCacheAdapter(),
                builder.getDnpContextRx(),
                builder.getS3ClientOwnerRx());
    }

    /**
     * Build an instance of S3ClientRx based on populated builder object.
     *
     * @param builder the S3ClientRxBuilder
     * @return S3ClientRx
     */
    public static S3ClientRx buildNoPolicyClient(S3ClientRxBuilder builder) {
        if (!builder.isReadyNoPolicyClient()) {
            throw new IllegalStateException(
                    "Cannot build S3ClientRxImpl, Builder incompletely populated:" + builder.toString());
        }
        return new S3ClientRxImpl(builder.getVertx(),
                builder.getDnpHeaderData(),
                builder.getAwsClientConfiguration(),
                builder.getS3Client(),
                builder.getS3AsyncClient(),
                builder.getWorldviewMetricRegistry(),
                builder.getClientSchemaManager(),
                builder.getPolicyClientRx(),
                builder.getSolutionClient(),
                builder.getRedisClient(),
                builder.getEventClientRx(),
                builder.getMessageClientRx(),
                builder.getWvFactGenerationConfig(),
                builder.getWvAccessControls(),
                builder.getContextLogger(),
                builder.getModuleContext(),
                builder.getCacheAdapter(),
                builder.getDnpContextRx(),
                builder.getS3ClientOwnerRx());
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<Boolean> doesObjectExist(S3TypeEnum s3TypeEnum, String keyRelative, S3Options s3Options) {
        contextLogger.debug("Invoked doesObjectExist on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        String versionId = getVersionId(s3TypeEnum, s3Options);

        Single<Boolean> action = doesObjectExistInternal(s3TypeEnum, keyRelative, versionId)
                .onErrorResumeNext(ex -> {
                    contextLogger.warn("Unknown error = " + ex.getMessage(), ex);
                    return Single.error(ex);
                });
        return wrapInMetricsSingle(action, S3MetricsEnum.DOES_OBJECT_EXISTS);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<HeadObjectResponse> headObject(S3TypeEnum s3TypeEnum, String keyRelative, S3Options s3Options) {
        contextLogger.debug("Invoked headObject on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Maybe.error(emptyKeyRelativeException());
        }

        String versionId = getVersionId(s3TypeEnum, s3Options);

        Maybe<HeadObjectResponse> action = headObjectInternal(s3TypeEnum, keyRelative, versionId)
                .map(headObjectResponse -> {
                    // remove the "schema-" prefix from the metadata keys and convert them to camel case
                    HeadObjectResponse.Builder builder = headObjectResponse.toBuilder();
                    Map<String, String> metadataFromS3 = headObjectResponse.metadata();
                    Map<String, String> metadata = removeSchemaPrefixFromMetadata(metadataFromS3);
                    metadata = S3Utils.convertMetadataKeysToCamelCase(metadata);
                    metadata = removeAccessControlsFieldsFromMetadata(metadata);
                    return builder.metadata(metadata).build();
                })
                .onErrorResumeNext(ex -> {
                    contextLogger.debug(String.format("Error when calling headObject for key relative %s",
                            keyRelative), ex);
                    if (ex instanceof NoSuchKeyException || (ex.getMessage() != null
                            && (ex.getMessage().contains("NoSuchKeyException")
                            || ex.getMessage().contains("The specified version does not exist")
                            || ex.getMessage().contains("Invalid version id specified")
                            || ex.getMessage().contains("null")))
                    ) {
                        return Maybe.empty();
                    } else {
                        return Maybe.error(ex);
                    }
                });
        return wrapInMetricsMaybe(action, S3MetricsEnum.HEAD_OBJECT);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<ListObjectsV2Response> listObjects(S3TypeEnum s3TypeEnum, String keyRelative, S3Options s3Options) {
        contextLogger.debug("Invoked listObjects on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            keyRelative = "";
        }

        String finalKeyRelative = keyRelative;
        s3FileToBeCheckedOnOldPath.remove(finalKeyRelative);
        Maybe<ListObjectsV2Response> action = getMaxKeysToList(s3Options)
                .flatMap(maxKeysToList -> listObjectsInternal(
                        s3TypeEnum,
                        finalKeyRelative,
                        maxKeysToList,
                        null).toMaybe());

        return wrapInMetricsMaybe(action, S3MetricsEnum.LIST_OBJECTS);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<ListObjectsV2Response> listNextBatchOfObjects(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            String continuationToken,
            S3Options s3Options) {
        contextLogger.debug("Invoked listNextBatchOfObjects on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            keyRelative = "";
        }

        String finalKeyRelative = keyRelative;
        s3FileToBeCheckedOnOldPath.remove(finalKeyRelative);
        Maybe<ListObjectsV2Response> action = getMaxKeysToList(s3Options)
                .flatMap(maxKeysToList -> listObjectsInternal(
                        s3TypeEnum,
                        finalKeyRelative,
                        maxKeysToList,
                        continuationToken).toMaybe());

        return wrapInMetricsMaybe(action, S3MetricsEnum.LIST_NEXT_BATCH_OF_OBJECTS);
    }

    @Override
    public Maybe<ListObjectVersionsResponse> listObjectVersions(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            S3Options s3Options) {

        contextLogger.debug("Invoked listObjectVersions on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // check if the s3TypeEnum supports versioning
        if (!isVersioningSupported(s3TypeEnum)) {
            return Maybe.error(new BadRequestException("The provided s3Type does not support object versioning"));
        }

        // handle empty key relative
        if (StringUtils.isEmpty(keyRelative)) {
            return Maybe.error(emptyKeyRelativeException());
        }

        // default values
        String keyMarker = null;
        String versionIdMarker = null;
        int maxKeysToList = 1000;

        if (Objects.nonNull(s3Options)) {
            if (StringUtils.isNotEmpty(s3Options.getKeyMarker())) {
                keyMarker = s3Options.getKeyMarker();
            }
            if (StringUtils.isNotEmpty(s3Options.getVersionIdMarker())) {
                versionIdMarker = s3Options.getVersionIdMarker();
            }
            int maxKeys = s3Options.getMaxKeysToList() == 0 ? 1000 : s3Options.getMaxKeysToList();
            if (maxKeys > 0 && maxKeys <= 1000) {
                maxKeysToList = maxKeys;
            } else {
                return Maybe.error(new BadRequestException("Invalid maxKeysToList passed in S3Options. Please provide "
                        + "a value between 1 and 1000"));
            }
        }

        Maybe<ListObjectVersionsResponse> action = listObjectVersionsInternal(s3TypeEnum, keyRelative,
                keyMarker, versionIdMarker, maxKeysToList);
        return wrapInMetricsMaybe(action, S3MetricsEnum.LIST_OBJECT_VERSIONS);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<JsonObject> getModeledObject(S3TypeEnum s3TypeEnum, String keyRelative, S3Options s3Options) {
        contextLogger.debug("Invoked getObject on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Maybe.error(emptyKeyRelativeException());
        }

        String versionId = isVersioningSupported(s3TypeEnum) && Objects.nonNull(s3Options)
                && s3Options.getVersionId() != null
                ? s3Options.getVersionId()
                : LATEST_VERSION_GUID;

        var action = Maybe.<JsonObject>empty();
        if (cacheAdapter.getGlobalCacheEnabled() && cacheAdapter.getWvCacheConfig().isEnableS3DataCache()) {
            action = cacheAdapter.getWithLoader(getCacheKey(s3TypeEnum, keyRelative, versionId),
                    createDataLoader(),
                    contextLogger,
                    dnpHeaderData,
                    isLinkingOn,
                    linkingOffObjectTypes,
                    false,
                    tokenClient
            ).onErrorResumeNext(throwable -> {
                // if memcached server error belongs to any of the following, fetch object from S3 as fallback strategy
                List<CacheException.Code> errCodes = List.of(
                        CacheException.Code.SERVER_UNREACHABLE,
                        CacheException.Code.SERVER_BUSY,
                        CacheException.Code.SERVER_OTHERS,
                        CacheException.Code.UNKNOWN);
                if (throwable instanceof CacheException && errCodes.contains(((CacheException) throwable).getCode())) {
                    s3FileToBeCheckedOnOldPath.remove(keyRelative);
                    return getModeledObjectWithFullKeyWithVersion(getCacheKey(s3TypeEnum, keyRelative, versionId));
                } else {
                    return Maybe.error(throwable);
                }
            });
        } else {
            action = getModeledObjectWithFullKeyWithVersion(getCacheKey(s3TypeEnum, keyRelative, versionId));
        }

        return wrapInMetricsMaybe(action, S3MetricsEnum.GET_MODELED_OBJECT);
    }

    @Override
    public Maybe<JsonObject> getModeledObject(String id, S3Options s3Options) {

        return getS3BucketTypeAndKeyRelative(id)
                .flatMap(bucketAndKeyRelativePair ->
                        getModeledObject(S3TypeEnum.valueOf(bucketAndKeyRelativePair.getLeft()),
                                bucketAndKeyRelativePair.getRight(),
                                s3Options));
    }

    private Maybe<Pair<String,String>> getS3BucketTypeAndKeyRelative(String id) {

        if (isEmpty(id)) {
            return Maybe.error(new BadRequestException("The default Id cannot be empty or null"));
        }

        String[] splittedStr = id.split("#", 2);

        if (splittedStr.length != 2) {
            return Maybe.error(new BadRequestException(
                    "The default Id should be in the correct format: <bucket-type>#<keyRelative>"));
        }

        if (!Arrays.stream(S3TypeEnum.values())
                .filter(x -> splittedStr[0].equals(x.toString()))
                .findFirst()
                .isPresent()) {
            return Maybe.error(new BadRequestException(
                    "Bucket name" + splittedStr[0]
                            + " is invalid. It can be any of "
                            + Arrays.toString(S3TypeEnum.values())
                            + " only"));
        }

        return Maybe.just(Pair.of(splittedStr[0], splittedStr[1]));

    }

    private Maybe<JsonObject> getModeledObjectWithFullKeyWithVersion(String fullKeyWithVersion) {
        var s3PathComponents = getS3ObjectPathComponents(fullKeyWithVersion);
        var s3TypeEnum = s3PathComponents.getLeft();
        var keyRelative = s3PathComponents.getMiddle();
        var versionId = LATEST_VERSION_GUID.equals(s3PathComponents.getRight()) ? null : s3PathComponents.getRight();

        return getObjectMetadataInternal(s3TypeEnum, keyRelative, versionId)
                .filter(metadata -> hasAccess(keyRelative, metadata))
                .switchIfEmpty(Maybe.empty())
                .flatMap(metadata -> getModeledObjectInternal(
                        s3TypeEnum, keyRelative, versionId).toMaybe())
                .onErrorResumeNext(ex -> {
                    return handleExceptionMaybe(ex, s3TypeEnum, keyRelative);
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<byte[]> getUnmodeledObjectAsBytes(S3TypeEnum s3TypeEnum, String keyRelative, S3Options s3Options) {
        contextLogger.debug("Invoked getUnmodeledObjectAsBytes on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Maybe.error(emptyKeyRelativeException());
        }

        s3FileToBeCheckedOnOldPath.remove(keyRelative);
        return getUnmodeledObjectAsBytesInternal(s3TypeEnum, keyRelative, s3Options);
    }

    private Maybe<byte[]> getUnmodeledObjectAsBytesInternal(S3TypeEnum s3TypeEnum, String keyRelative,
                                                            S3Options s3Options) {
        String versionId = getVersionId(s3TypeEnum, s3Options);
        Maybe<byte[]> action = getObjectInternal(s3TypeEnum, keyRelative, versionId).toMaybe()
                .flatMap(getObjectResponse -> {
                    // access control
                    Map<String, String> metadata =
                            S3Utils.convertMetadataKeysToCamelCase(
                                    getObjectResponse.response().metadata());
                    // return empty if user does not have access
                    if (!hasAccess(keyRelative, metadata)) {
                        return Maybe.empty();
                    }
                    return Maybe.just(getObjectResponse.asByteArray());
                })
                .onErrorResumeNext(ex -> {
                    return fallbackWithExceptionHandling(ex, keyRelative,
                            () -> getUnmodeledObjectAsBytesInternal(s3TypeEnum, keyRelative, s3Options),
                            () -> handleExceptionMaybe(ex, s3TypeEnum, keyRelative),
                            Maybe.class);
                });

        return wrapInMetricsMaybe(action, S3MetricsEnum.GET_UNMODELED_OBJECT_AS_BYTES);
    }

    /**
     * This function was created for the specific use that system apps will need to read from NOS' S3 in order to get
     *  the solution id. In general, one should use getUnmodeledObjectAsBytes instead
     * @param s3TypeEnum       - s3TypeEnum
     * @param keyRelative      - key relative
     * @param application      - the target application to read S3 data from
     * @return the unmodeled object as bytes for the target application
     */
    public Maybe<byte[]> getUnmodeledObjectAsBytesForTargetApplication(S3TypeEnum s3TypeEnum,
                                                                       String keyRelative,
                                                                       String application) {
        contextLogger.debug("Invoked getUnmodeledObjectAsBytes on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Maybe.error(emptyKeyRelativeException());
        }

        String versionId = null;
        Maybe<byte[]> action = getObjectInternalForTargetApplication(s3TypeEnum, keyRelative, versionId, application)
                .toMaybe()
                .flatMap(getObjectResponse -> {
                    // access control
                    Map<String, String> metadata = S3Utils.convertMetadataKeysToCamelCase(
                            getObjectResponse.response().metadata());
                    // return empty if user does not have access
                    if (!hasAccess(keyRelative, metadata)) {
                        return Maybe.empty();
                    }
                    return Maybe.just(getObjectResponse.asByteArray());
                })
                .onErrorResumeNext(ex -> {
                    return fallbackWithExceptionHandling(ex, keyRelative,
                            () -> getUnmodeledObjectAsBytesForTargetApplication(s3TypeEnum, keyRelative, application),
                            () -> handleExceptionMaybe(ex, s3TypeEnum, keyRelative),
                            Maybe.class);
                });

        return wrapInMetricsMaybe(action, S3MetricsEnum.GET_UNMODELED_OBJECT_AS_BYTES);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<Map<String, String>> getMetadata(S3TypeEnum s3TypeEnum, String keyRelative, S3Options s3Options) {
        contextLogger.debug("Invoked getMetadata on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Maybe.error(emptyKeyRelativeException());
        }

        String versionId = getVersionId(s3TypeEnum, s3Options);
        Maybe<Map<String, String>> action =
                getObjectMetadataInternal(s3TypeEnum, keyRelative, versionId)
                        .toMaybe()
                        .flatMap(metadataFromS3 -> {
                            // access control
                            Map<String, String> metadataWithPrefix = S3Utils
                                    .convertMetadataKeysToCamelCase(metadataFromS3);
                            Map<String, String> metadata = removeSchemaPrefixFromMetadata(metadataWithPrefix);

                            // return empty if user does not have access
                            if (!hasAccess(keyRelative, metadata)) {
                                return Maybe.empty();
                            }

                            metadata = removeAccessControlsFieldsFromMetadata(metadata);
                            return Maybe.just(metadata);
                        })
                        .onErrorResumeNext(ex -> {
                            return handleExceptionMaybe(ex, s3TypeEnum, keyRelative);
                        });

        return wrapInMetricsMaybe(action, S3MetricsEnum.GET_METADATA);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<Map<String, String>> getTags(S3TypeEnum s3TypeEnum, String keyRelative, S3Options s3Options) {
        contextLogger.debug("Invoked getTags on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Maybe.error(emptyKeyRelativeException());
        }

        String versionId = getVersionId(s3TypeEnum, s3Options);
        Maybe<Map<String, String>> action = getTagsInternal(s3TypeEnum, keyRelative, versionId)
                .map(getObjectTaggingResponse ->
                        getObjectTaggingResponse.tagSet().stream()
                                .map(tag -> {
                                    if (tag.key() != null
                                            && tag.key().contains(OBJECT_ID_KEYWORD)) {
                                        contextLogger.debug("getTags tag.value():" + tag.value());
                                        byte[] decodedBytes = Base64.getDecoder().decode(tag.value());
                                        contextLogger.debug("getTags decodedBytes:" + Arrays.toString(decodedBytes));
                                        String decodedTagValue = new String(decodedBytes);
                                        contextLogger.debug("getTags decodedTagValue:" + decodedTagValue);
                                        return Tag.builder()
                                                .key(tag.key())
                                                .value(decodedTagValue)
                                                .build();
                                    }
                                    return tag;
                                }).collect(Collectors.toMap(Tag::key, Tag::value)))
                .onErrorResumeNext(ex -> {
                    return fallbackWithExceptionHandling(ex, keyRelative,
                            () -> getTags(s3TypeEnum, keyRelative, s3Options),
                            () -> handleExceptionMaybe(ex, s3TypeEnum, keyRelative),
                            Maybe.class);
                });

        return wrapInMetricsMaybe(action, S3MetricsEnum.GET_TAGS);
    }

    /**
     * Puts the object’s tags stored in Amazon S3 under the specified bucket and key.
     *
     * @param s3TypeEnum  S3 compartment type
     * @param keyRelative message specific suffix string to be appended to keyPrefix
     * @param tagsList    contains the tags that should be set on the s3 object
     * @return {@code Single<byte[]>} Representing the object tagging response in the putTags API.
     */
    public Single<PutTagsResult> putTags(S3TypeEnum s3TypeEnum, String keyRelative, JsonObject tagsList) {
        return putTags(s3TypeEnum, keyRelative, tagsList, null);
    }

    /**
     * Puts the object’s tags stored in Amazon S3 under the specified bucket and key.
     *
     * @param s3TypeEnum  S3 compartment type
     * @param keyRelative message specific suffix string to be appended to keyPrefix
     * @param tagsList    contains the tags that should be set on the s3 object
     * @param s3Options   The {@link S3Options} object built using the {@link S3Options.Builder}
     *                    containing optional information
     * @return {@code Single<byte[]>} Representing the object tagging response in the putTags API.
     */
    public Single<PutTagsResult> putTags(S3TypeEnum s3TypeEnum,
                                         String keyRelative,
                                         JsonObject tagsList,
                                         S3Options s3Options) {
        contextLogger.debug("Invoked putTags on S3ClientRx, s3TypeEnum:{}, keyRelative:{} with tagsList: {}",
                s3TypeEnum, keyRelative, tagsList);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Single.error(emptyKeyRelativeException());
        }

        String versionId = getVersionId(s3TypeEnum, s3Options);
        Single<PutTagsResult> action = getObjectMetadata(s3TypeEnum, keyRelative)
                .flatMap(metadata -> {
                    boolean hasAccess = hasAccess(keyRelative, metadata);
                    if (!hasAccess) {
                        throw accessDeniedException();
                    }
                    return putTagsInternal(s3TypeEnum, keyRelative,
                            tagsList, versionId)
                            .map(awsResponse ->
                                    new PutTagsResult(awsResponse.versionId()));
                }).onErrorResumeNext(ex -> fallbackWithExceptionHandling(ex, keyRelative,
                        () -> putTags(s3TypeEnum, keyRelative, tagsList, s3Options),
                        () -> handleExceptionSingle(ex, s3TypeEnum, keyRelative, versionId),
                        Single.class));

        return wrapInMetricsSingle(action, S3MetricsEnum.PUT_TAGS);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> putModeledObject(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            JsonObject jsonObject,
            S3Options s3Options) {
        contextLogger.debug("Invoked putObject on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Single.error(emptyKeyRelativeException());
        }

        AtomicReference<String> cacheKeyForOptimisticLocking = new AtomicReference<>("");
        Single<PutObjectResponse> action = lockEntryInMemcacheForOptimisticLocking(s3Options,
                s3TypeEnum,
                keyRelative,
                cacheKeyForOptimisticLocking)
                .andThen(doesObjectExistInternal(s3TypeEnum, keyRelative))
                .flatMap(exists -> {
                    if (exists) {
                        throw keyAlreadyExistsException(keyRelative);
                    }
                    //To ensure, new s3 object always gets stored on s3 path - partitioned by ownerId
                    s3FileToBeCheckedOnOldPath.remove(keyRelative);
                    generateDefaultIdIfIdNotPresent(jsonObject, s3TypeEnum, keyRelative);
                    initializeDataVersionForCreate(jsonObject, s3Options);
                    return authorizeByS3ClientOwner(jsonObject, new JsonObject(),
                            WorldviewWorkflowHelper.S3WriteOperation.CREATE, keyRelative)
                            .flatMap(authorizedJsonObject -> putModeledObjectInternal(s3TypeEnum, keyRelative,
                                    jsonObject, false, null, null));
                })
                .onErrorResumeNext(e -> {
                    contextLogger.error("Error in putModeledObject: {}", e.getMessage(), e);
                    return Single.error(e);
                })
                .delay(OPTIMISTIC_LOCK_INVALIDATION_DELAY_MS, TimeUnit.MILLISECONDS)
                .doFinally(() -> {
                    if (s3Options != null
                            && s3Options.getEnableOptimisticLocking()) {
                        invalidateCacheKey(cacheKeyForOptimisticLocking.get())
                                .subscribeOn(Schedulers.io())
                                .subscribe();
                    }
                });
        return wrapInMetricsSingle(action, S3MetricsEnum.PUT_MODELED_OBJECT);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> putUnmodeledObjectAsBytes(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            byte[] bytes,
            S3Options s3Options) {
        contextLogger.debug("Invoked putObjectAsBytes on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Single.error(emptyKeyRelativeException());
        }

        // check if object already exists
        Single<PutObjectResponse> action =
                authorizeByS3ClientOwner(keyRelative)
                        .andThen(doesObjectExistInternal(s3TypeEnum, keyRelative)
                        .flatMap(objectExists -> {
                            if (objectExists) {
                                return Single.error(keyAlreadyExistsException(keyRelative));
                            }
                            //To ensure, new s3 object always gets stored on s3 path - partitioned by ownerId
                            s3FileToBeCheckedOnOldPath.remove(keyRelative);
                            // prepare metadata to store in s3
                            Map<String, String> metadata = new HashMap<>();
                            if (s3Options != null && s3Options.getMetadataForUnmodeledObject() != null) {
                                metadata = s3Options.getMetadataForUnmodeledObject();
                            }
                            // put ownerId
                            metadata.put(OWNER_ID, ownerId);
                            // put contextualOwnerId
                            if (StringUtils.isNotEmpty(contextualOwner)) {
                                metadata.put(CONTEXTUAL_OWNER_ID, contextualOwner);
                            }
                            // put createdByUserId, creationDateTime
                            var currentTime = String.valueOf(DnpUtils.utcNow());
                            var userId = getUserId();
                            metadata.put(CREATED_BY_USER_ID, userId);
                            metadata.put(CREATION_DATE_TIME, currentTime);
                            metadata.put(LAST_UPDATED_DATE_TIME, currentTime);
                            metadata.put(LAST_UPDATED_BY_USER_ID, userId);

                            return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                    "application/octet-stream",
                                    Utils.convertMetadataKeysToSnakeCase(metadata), false, null);
                        }));

        return wrapInMetricsSingle(action, S3MetricsEnum.PUT_UNMODELED_OBJECT_AS_BYTES);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> updateModeledObject(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            JsonObject jsonObject,
            S3Options s3Options) {
        contextLogger.debug("Invoked updateObject on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Single.error(emptyKeyRelativeException());
        }
        generateDefaultIdIfIdNotPresent(jsonObject, s3TypeEnum, keyRelative);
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
                .andThen(updateModeledObjectHelper(s3TypeEnum, keyRelative, jsonObject, s3Options))
                .delay(OPTIMISTIC_LOCK_INVALIDATION_DELAY_MS, TimeUnit.MILLISECONDS)
                .doFinally(() -> {
                    if (s3Options != null
                            && s3Options.getEnableOptimisticLocking()) {
                        invalidateCacheKey(cacheKeyForOptimisticLocking.get())
                                .subscribeOn(Schedulers.io())
                                .subscribe();
                    }
                });

        return wrapInMetricsSingle(action, S3MetricsEnum.UPDATE_MODELED_OBJECT);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> updateUnmodeledObjectAsBytes(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            byte[] bytes,
            S3Options s3Options) {
        contextLogger.debug("Invoked updateObjectAsBytes on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Single.error(emptyKeyRelativeException());
        }

        String s3ETag = s3Options != null ? s3Options.getETag() : null;

        // check if object exists
        Single<PutObjectResponse> action =
                authorizeByS3ClientOwner(keyRelative)
                        .andThen(getObjectMetadataInternal(s3TypeEnum, keyRelative)
                        .flatMap(metadataFromS3 -> {
                            if (metadataFromS3 == null) {
                                throw keyRelativeNotFoundException(keyRelative);
                            }

                            // access control
                            metadataFromS3 = S3Utils.convertMetadataKeysToCamelCase(metadataFromS3);
                            // throw exception if user does not have access
                            if (!hasAccess(keyRelative, metadataFromS3, true)) {
                                throw accessDeniedException();
                            }

                            // create metadata and add ownerId
                            Map<String, String> metadata = new HashMap<>();
                            if (s3Options != null && s3Options.getMetadataForUnmodeledObject() != null) {
                                metadata = s3Options.getMetadataForUnmodeledObject();
                            }
                            metadata.put(OWNER_ID, ownerId);
                            // put contextualOwnerId
                            if (StringUtils.isNotEmpty(contextualOwner)) {
                                metadata.put(CONTEXTUAL_OWNER_ID, contextualOwner);
                            }
                            // put createdByUserId, lastUpdatedByUserId, creationDateTime and lastUpdatedDateTime
                            metadata.put(CREATED_BY_USER_ID, metadataFromS3.getOrDefault(CREATED_BY_USER_ID, ""));
                            metadata.put(LAST_UPDATED_BY_USER_ID, getUserId());
                            metadata.put(CREATION_DATE_TIME, metadataFromS3.getOrDefault(CREATION_DATE_TIME, ""));
                            metadata.put(LAST_UPDATED_DATE_TIME, String.valueOf(DnpUtils.utcNow()));

                            // prepare metadata to store in s3
                            Map<String, String> metadataToS3 = Utils.convertMetadataKeysToSnakeCase(metadata);

                            return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                    "application/octet-stream", metadataToS3, true, s3ETag);
                        }));

        return wrapInMetricsSingle(action, S3MetricsEnum.UPDATE_UNMODELED_OBJECT_AS_BYTES);
    }

    /**
     * Authorization of the incoming write request to S3.
     *
     * @param jsonObject - incoming object
     * @param existingObject - existing object if applicable
     * @param operation - type of s3 operation
     * @param keys - s3 relative key
     * @return incoming object
     */
    private Single<JsonObject> authorizeByS3ClientOwner(JsonObject jsonObject, JsonObject existingObject,
                                                        WorldviewWorkflowHelper.S3WriteOperation operation,
                                                        String... keys) {
        for (String key : keys) {
            if (key.startsWith("http")) {
                if (s3ClientOwner != null
                        && key.startsWith("http")
                        && !key.contains(OWNER_ID_IN_PRESIGNEDURL + ownerId + "/" + s3ClientOwner + "/")) {
                    return Single.error(new
                            AccessDeniedException(AUTHORIZE_S3_CLIENT_OWNER_ERR_MSG + key));
                } else if (s3ClientOwner == null
                        && Arrays.stream(S3ClientOwner.values())
                        .anyMatch(x -> key.contains(OWNER_ID_IN_PRESIGNEDURL + ownerId + "/" + x + "/"))) {
                    return Single.error(
                            new AccessDeniedException(AUTHORIZE_S3_CLIENT_OWNER_ERR_MSG + key));
                }
            } else {
                if (key.contains(S3ClientOwner.TRACELINK_TWF.toString())) {
                    if (s3ClientOwner != null && !key.startsWith(s3ClientOwner + "/")) {
                        return Single.error(new AccessDeniedException("S3 client owner "
                                + "doesn't match with keyRelative prefix: " + key));
                    } else if (s3ClientOwner == null) {
                        return WorldviewWorkflowHelper.validateTransactionWorkflow(jsonObject,
                                existingObject, operation, key, contextLogger);
                    }
                }
            }
        }
        return Single.just(existingObject);
    }

    private Completable authorizeByS3ClientOwner(String... keys) {
        for (String key : keys) {
            if (key.startsWith("http")) {

                if (s3ClientOwner != null
                        && key.startsWith("http")
                        && !key.contains(OWNER_ID_IN_PRESIGNEDURL + ownerId + "/" + s3ClientOwner + "/")) {
                    return Completable.error(new
                            AccessDeniedException(AUTHORIZE_S3_CLIENT_OWNER_ERR_MSG + key));
                } else if (s3ClientOwner == null
                        && Arrays.stream(S3ClientOwner.values())
                        .filter(x -> key.contains(OWNER_ID_IN_PRESIGNEDURL + ownerId + "/" + x + "/"))
                        .findFirst().isPresent()) {
                    return Completable.error(
                            new AccessDeniedException(AUTHORIZE_S3_CLIENT_OWNER_ERR_MSG + key));
                }

            } else {
                if (s3ClientOwner != null
                        && !key.startsWith(s3ClientOwner + "/")) {
                    return Completable.error(new
                            AccessDeniedException("S3 client owner doesn't match with keyRelative prefix: " + key));
                } else if (s3ClientOwner == null
                        && Arrays.stream(S3ClientOwner.values())
                        .filter(x -> key.startsWith(x + "/"))
                        .findFirst().isPresent()) {
                    return Completable.error(
                            new AccessDeniedException(AUTHORIZE_S3_CLIENT_OWNER_ERR_MSG + key));
                }
            }
        }
        return Completable.complete();
    }

    private Completable lockEntryInMemcacheForOptimisticLocking(S3Options s3Options,
                                                                S3TypeEnum s3TypeEnum,
                                                                String keyRelative,
                                                                AtomicReference<String> cacheKeyForOptimisticLocking) {
        if (s3Options != null
                && s3Options.getEnableOptimisticLocking()) {
            return Single.just(OPTIMISTIC_LOCK_PREFIX
                            + generateKey(s3TypeEnum, keyRelative))
                    .flatMap(s3AbsolutePathKey -> MemCacheKey
                            .genHashKeyStringSHA512(s3AbsolutePathKey, contextLogger))
                    .flatMap(optimisticLockKey -> lockCacheKey(optimisticLockKey,
                            OPTIMISTIC_LOCKING_EXPIRY_TIMEOUT)
                            .doOnSuccess(result -> {
                                Throwable throwable = result.getThrowable();
                                if (Objects.nonNull(throwable)) {
                                    //This conditioning needs to be enhanced to not throw OLE
                                    //in case granting of lock fails due to memcache instability.
                                    throwOLEOnFailToAcquireMemcacheLock(keyRelative,
                                            optimisticLockKey, throwable);
                                }
                                cacheKeyForOptimisticLocking.set(optimisticLockKey);
                            })).ignoreElement();
        } else {
            contextLogger.debug("S3_OPTIMISTIC_LOCKING: disabled");
            return Completable.complete();
        }
    }

    private void throwOLEOnDataVersionMismatch(String keyRelative,
                                               Integer storedDataVersion,
                                               Integer requestedDataVersion) throws OptimisticLockingException {
        String errMsg = String.format("The S3 Object %s being written with dataVersion %d"
                        + " has already been persisted by another transaction with dataVersion %d."
                        + " Please re-read the object, and persist it with the correct data.",
                keyRelative, requestedDataVersion, storedDataVersion);
        contextLogger.error("S3_OPTIMISTIC_LOCKING: " + errMsg);
        throw new OptimisticLockingException(errMsg);
    }

    private void throwOLEOnFailToAcquireMemcacheLock(String keyRelative,
                                                     String cacheKey,
                                                     Throwable th) throws OptimisticLockingException {
        contextLogger.error(String.format("S3_OPTIMISTIC_LOCKING: "
                        + "Unable to acquire memcache lock "
                        + "for cacheKey: %s",
                cacheKey), th);
        throw new OptimisticLockingException(String.format(
                "The S3 Object %s you are attempting to update is currently locked, "
                        + "and being updated by another transaction. "
                        + "Please re-read this object and "
                        + "retry this transaction after some time.", keyRelative), th);
    }

    private Map<String, String> validateDataVersionForOptimisticLocking(String keyRelative,
                                                                        JsonObject jsonObjectToBePersisted,
                                                                        Map<String, String> metadataOfStoredObject)
            throws OptimisticLockingException, BadRequestException {

        Integer requestedDataVersion = getDataVersionFromRequestedJsonObject(jsonObjectToBePersisted) + 1;
        Integer storedDataVersion = getDataVersionFromStoredObjMetadata(metadataOfStoredObject);

        if (requestedDataVersion <= storedDataVersion) {
            throwOLEOnDataVersionMismatch(keyRelative, storedDataVersion, requestedDataVersion);
        }
        contextLogger.debug("S3_OPTIMISTIC_LOCKING: S3 Key Relative: {}, "
                        + "New Data Version: {}, "
                        + "Existing Data Version: {}", keyRelative,
                requestedDataVersion, storedDataVersion);
        jsonObjectToBePersisted.put(DATA_VERSION, requestedDataVersion);
        return metadataOfStoredObject;
    }

    private Integer getDataVersionFromRequestedJsonObject(JsonObject jsonObject) throws BadRequestException {
        try {
            Integer dataVersionFromRequestedObject = jsonObject.getInteger(DATA_VERSION);
            if (dataVersionFromRequestedObject == null) {
                return 0;
            } else {
                return dataVersionFromRequestedObject;
            }
        } catch (ClassCastException ex) {
            /***
             * This value is set by the application, if its being set incorrectly,
             * the transaction needs to be disrupted, so that it can be corrected.
             */
            contextLogger.error("S3_OPTIMISTIC_LOCKING: Error occurred when fetching "
                    + "the data version from jsonObject", ex);
            throw new BadRequestException(ex.getMessage(), ex);
        }
    }

    private Integer getDataVersionFromStoredObjMetadata(Map<String, String> metadata) {
        try {
            Integer dataVersionFromMetadata = Integer.valueOf(metadata.get(DATA_VERSION));
            if (dataVersionFromMetadata == null) {
                return 0;
            } else {
                return dataVersionFromMetadata;
            }
        } catch (Exception ex) {
            /***
             * For any dirty value for dataVersion existing on historically stored s3 objects,
             * recover and repair dataVersion by defaulting to zero.
             */
            contextLogger.debug("S3_OPTIMISTIC_LOCKING: Unable to fetch data version from existing object"
                    + " defaulting it to zero", ex);
            return 0;
        }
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
    private Single<PutObjectResponse> updateModeledObjectHelper(S3TypeEnum s3TypeEnum, String keyRelative,
                                                                JsonObject jsonObject, S3Options s3Options) {
        String s3ETag = s3Options != null ? s3Options.getETag() : null;
        return getObjectMetadata(s3TypeEnum, keyRelative)
                .map(metadata -> {
                    boolean hasAccess = hasAccess(keyRelative, metadata, true);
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
                .flatMap(objectFromStore -> authorizeByS3ClientOwner(jsonObject, objectFromStore,
                        WorldviewWorkflowHelper.S3WriteOperation.UPDATE, keyRelative)
                        .flatMap(authorizedJsonObject ->
                                putModeledObjectInternal(s3TypeEnum, keyRelative, jsonObject,
                                true, objectFromStore, s3ETag)))
                .onErrorResumeNext(ex -> fallbackWithExceptionHandling(ex, keyRelative,
                        () -> updateModeledObject(s3TypeEnum, keyRelative, jsonObject, s3Options),
                        () -> {
                            if (ex instanceof NoSuchKeyException || ex.getMessage().contains("NoSuchKeyException")) {
                                return Single.error(keyRelativeNotFoundException(keyRelative));
                            }
                            contextLogger.error("Error in putModeledObject: {}", ex);
                            return Single.error(ex);
                        },
                        Single.class));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<Boolean> deleteObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.debug("Invoked deleteObject on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Single.error(emptyKeyRelativeException());
        }

        // check if object exists
        Single<Boolean> action = authorizeByS3ClientOwner(keyRelative)
                .andThen(getObjectMetadataInternal(s3TypeEnum, keyRelative)
                .flatMap(metadata -> {
                    if (Objects.isNull(metadata)) {
                        return Single.error(keyRelativeNotFoundException(keyRelative));
                    }
                    if (!hasAccess(keyRelative, metadata)) {
                        contextLogger.debug("The user does not have access to delete key: {}", keyRelative);
                        return Single.error(accessDeniedException());
                    }
                    return deleteObjectInternal(s3TypeEnum, keyRelative, metadata);
                }));

        return wrapInMetricsSingle(action, S3MetricsEnum.DELETE_OBJECT);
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
                .flatMap(obj -> authorizeByS3ClientOwner(jsonObject, obj,
                        WorldviewWorkflowHelper.S3WriteOperation.UPDATE, keyRelative)
                        .flatMap(authorizedJsonObject -> {
                            //#5 save data into s3
                            return putModeledObjectInternal(s3TypeEnum, keyRelative, jsonObject,
                                    isUpdate, obj, s3ETag);
                        }));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<List<String>> deleteObjects(S3TypeEnum s3TypeEnum, List<String> keyRelatives) {
        contextLogger.debug("Invoked deleteObjects on S3ClientRx, s3TypeEnum:{}, keyRelatives:{}",
                s3TypeEnum, keyRelatives);

        Single<List<String>> action = authorizeByS3ClientOwner(keyRelatives.toArray(String[]::new))
                .andThen(getObjectsMetadata(s3TypeEnum, keyRelatives)
                .flatMap(listOfPairs -> Observable.fromIterable(listOfPairs)
                        .flatMapSingle(metadataInternal -> {
                            String keyRelative = metadataInternal.getKeyRelative();
                            Map<String, String> metadata = metadataInternal.getMetadata();
                            Throwable throwable = metadataInternal.getException();
                            if (Objects.nonNull(throwable)) {
                                contextLogger.debug("Failed to delete object with id: {}", keyRelative, throwable);
                                return Single.just(Pair.of(keyRelative, false));
                            }
                            if (hasAccess(keyRelative, metadata)) {
                                return deleteObjectInternal(s3TypeEnum, keyRelative, metadata)
                                        .map(isDeleted -> Pair.of(keyRelative, isDeleted))
                                        .onErrorResumeNext(e -> {
                                            contextLogger.debug("Failed to delete object with id: {}", keyRelative, e);
                                            return Single.just(Pair.of(keyRelative, false));
                                        });
                            } else {
                                contextLogger.debug("The user does not have access to delete key: {}", keyRelative);
                                return Single.just(Pair.of(keyRelative, false));
                            }
                        })
                        .filter(Pair::getRight)
                        .map(Pair::getLeft)
                        .toList()));

        return wrapInMetricsSingle(action, S3MetricsEnum.DELETE_OBJECTS);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<DeleteObjectResponse> deleteObjectV2(S3TypeEnum s3TypeEnum, String keyRelative, S3Options s3Options) {
        contextLogger.debug("Invoked deleteObject on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Single.error(emptyKeyRelativeException());
        }

        String versionId = getVersionId(s3TypeEnum, s3Options);

        // if versionId is a deleteMarker, get the latest object version
        Single<Map<String, String>> getObjectMetadataMaybe = authorizeByS3ClientOwner(keyRelative)
                .andThen(StringUtils.isNotEmpty(versionId)
                ? isADeleteMarker(s3TypeEnum, keyRelative, versionId)
                .flatMap(deleteMarker -> {
                    if (deleteMarker) {
                        return getLatestVersion(s3TypeEnum, keyRelative)
                                .flatMap(latestVersion -> getObjectMetadata(s3TypeEnum, keyRelative, latestVersion));
                    } else {
                        return getObjectMetadata(s3TypeEnum, keyRelative, versionId);
                    }
                })
                : getObjectMetadataInternal(s3TypeEnum, keyRelative));

        // check if object exists
        Single<DeleteObjectResponse> action = getObjectMetadataMaybe
                .flatMap(metadata -> {
                    if (Objects.isNull(metadata)) {
                        return Single.error(keyRelativeNotFoundException(keyRelative));
                    }
                    if (!hasAccess(keyRelative, metadata)) {
                        contextLogger.debug("The user does not have access to delete key: {}", keyRelative);
                        return Single.error(accessDeniedException());
                    }
                    return deleteObjectInternalV2(s3TypeEnum, keyRelative, metadata, versionId);
                })
                .onErrorResumeNext(throwable ->
                        handleExceptionSingle(throwable, s3TypeEnum, keyRelative, versionId));

        return wrapInMetricsSingle(action, S3MetricsEnum.DELETE_OBJECT_V2);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<DeleteObjectsResponse> deleteObjectsV2(
            S3TypeEnum s3TypeEnum, List<String> keyRelatives, S3Options s3Options) {
        contextLogger.debug("Invoked deleteObjects on S3ClientRx, s3TypeEnum:{}, keyRelatives:{}",
                s3TypeEnum, keyRelatives);

        AtomicReference<String> keyRelative = new AtomicReference<>(null);
        AtomicReference<String> versionId = new AtomicReference<>(null);
        List<String> versionIds = (isVersioningSupported(s3TypeEnum)
                && Objects.nonNull(s3Options)
                && Objects.nonNull(s3Options.getVersionIds()))
                ? s3Options.getVersionIds()
                : new ArrayList<>();
        Single<List<Pair<DeletedObject, S3Error>>> deletedObjectsPair =
                authorizeByS3ClientOwner(keyRelatives.toArray(String[]::new))
                .andThen(getVersionedObjectsMetadata(
                s3TypeEnum, keyRelatives, versionIds)
                .flatMap(listOfPairs -> Observable.fromIterable(listOfPairs)
                        .flatMapSingle(metadataInternal -> {
                            keyRelative.set(metadataInternal.getKeyRelative());
                            versionId.set(metadataInternal.getVersionId());
                            Throwable throwable = metadataInternal.getException();
                            if (Objects.nonNull(throwable)) {
                                return Single.just(Pair.of((DeletedObject) null, S3Error.builder()
                                        .key(keyRelative.get()).versionId(versionId.get())
                                        .code("400").message(throwable.getMessage())
                                        .build()));
                            }
                            Map<String, String> metadata = metadataInternal.getMetadata();
                            if (hasAccess(keyRelative.get(), metadata)) {
                                return deleteObjectInternalV2(s3TypeEnum, keyRelative.get(), metadata, versionId.get())
                                        .flatMap(deleteObjectResponse -> Single.just(Pair.of(DeletedObject.builder()
                                                .key(metadataInternal.getKeyRelative())
                                                .versionId(metadataInternal.getVersionId())
                                                .deleteMarker(deleteObjectResponse.deleteMarker())
                                                .build(), (S3Error) null)))
                                        .onErrorReturn(e -> {
                                            contextLogger.debug("Failed to delete object with id: {}",
                                                    keyRelative, e);
                                            return Pair.of(null, S3Error.builder()
                                                    .key(keyRelative.get())
                                                    .versionId(versionId.get())
                                                    .message(e.getMessage())
                                                    .build());
                                        });
                            } else {
                                contextLogger.debug("The user does not have access to delete key: {}", keyRelative);
                                return Single.just(Pair.of((DeletedObject) null, S3Error.builder()
                                        .key(keyRelative.get()).versionId(versionId.get())
                                        .code("403").message("Access Denied")
                                        .build()));
                            }
                        })
                        .toList()));

        Single<DeleteObjectsResponse> action = deletedObjectsPair.map(pairs -> {
            List<DeletedObject> deletedObjects = new ArrayList<>();
            List<S3Error> errors = new ArrayList<>();
            pairs.forEach(deletedObjectS3ErrorPair -> {
                DeletedObject deletedObject = deletedObjectS3ErrorPair.getLeft();
                S3Error s3Error = deletedObjectS3ErrorPair.getRight();
                if (Objects.nonNull(deletedObject)) {
                    deletedObjects.add(deletedObject);
                } else if (Objects.nonNull(s3Error)) {
                    errors.add(s3Error);
                }
            });
            return DeleteObjectsResponse.builder()
                    .deleted(deletedObjects)
                    .errors(errors)
                    .build();
        });

        return wrapInMetricsSingle(action, S3MetricsEnum.DELETE_OBJECTS_V2);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Deprecated
    public Single<String> getPresignedUrl(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            int signatureDurationInMinutes,
            S3Options s3Options) {
        contextLogger.debug("Invoked getPresignedUrl on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        Single<String> action = getPresignedUrlWithAuthzCheck(
                s3TypeEnum,
                keyRelative,
                signatureDurationInMinutes,
                s3Options
        );

        return wrapInMetricsSingle(action, S3MetricsEnum.GET_PRE_SIGNED_URL);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<String> generatePresignedUrl(S3PresignedRequest request) {
        Single<String> action;

        if (request instanceof S3PresignedToGetRequest) {
            action = doesObjectExistInternal(request.getS3Type(), request.getKeyRelative(), request.getVersionId())
                    .filter(exists -> exists)
                    .switchIfEmpty(Single.error(keyRelativeNotFoundException(request.getKeyRelative())))
                    .flatMap(exists -> hasAccess(request.getS3Type(), request.getKeyRelative()))
                    .filter(access -> access)
                    .switchIfEmpty(Single.error(
                            accessDeniedException("User does not have access to the object "
                                    + "to create GET presigned URL")))
                    .flatMap(access -> presignedUrlToGetInternal((S3PresignedToGetRequest) request))
                    .onErrorResumeNext(ex -> handleExceptionSingle(ex, request.getS3Type(), request.getKeyRelative(),
                            request.getVersionId()));
        } else if (request instanceof S3PresignedToPutRequest) {
            action = authorizeByS3ClientOwner(request.getKeyRelative())
                    .andThen(presignedUrlToPutInternal((S3PresignedToPutRequest) request, false));
        } else {
            action = Single.error(new BadRequestException("Invalid S3PresignedRequest"));
        }

        return wrapInMetricsSingle(action, S3MetricsEnum.GENERATE_PRESIGNED_URL);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<String> generatePresignedUrlV2(S3PresignedRequest request) {
        Single<String> action;

        if (request instanceof S3PresignedToGetRequest) {
            action = doesObjectExistInternal(request.getS3Type(), request.getKeyRelative(), request.getVersionId())
                    .filter(exists -> exists)
                    .switchIfEmpty(Single.error(keyRelativeNotFoundException(request.getKeyRelative())))
                    .flatMap(exists -> hasAccess(request.getS3Type(), request.getKeyRelative()))
                    .filter(access -> access)
                    .switchIfEmpty(Single.error(
                            accessDeniedException("User does not have access to the object "
                                    + "to create GET presigned URL")))
                    .flatMap(access -> presignedUrlToGetInternal((S3PresignedToGetRequest) request))
                    .onErrorResumeNext(ex -> handleExceptionSingle(ex, request.getS3Type(), request.getKeyRelative(),
                            request.getVersionId()));
        } else if (request instanceof S3PresignedToPutRequest) {
            action = authorizeByS3ClientOwner(request.getKeyRelative())
                    .andThen(presignedUrlToPutInternal((S3PresignedToPutRequest) request, true));
        } else {
            action = Single.error(new BadRequestException("Invalid S3PresignedRequest"));
        }

        return wrapInMetricsSingle(action, S3MetricsEnum.GENERATE_PRESIGNED_URL_V2);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> copyObject(S3TypeEnum sourceS3Type, String sourceKeyRelative,
                                                S3TypeEnum destinationS3Type, String destinationKeyRelative,
                                                S3Options s3Options) {
        contextLogger.debug("Invoked copyObject on S3ClientRx, sourceS3Type:{}, sourceKeyRelative:{}, "
                        + " destinationS3Type:{}, destinationKeyRelative:{} ",
                sourceS3Type, sourceKeyRelative, destinationS3Type, destinationKeyRelative);

        s3FileToBeCheckedOnOldPath.remove(sourceKeyRelative);
        String sourceVersionId = getVersionId(sourceS3Type, s3Options);

        /***
         * The doesObjectExistInternal is important call before calling the copyObject since it switches from
         * searching in the new path(with ownerId) to the old path by setting s3FileToBeCheckedOnOldPath.
         */
        Single<PutObjectResponse> action = authorizeByS3ClientOwner(destinationKeyRelative)
                .andThen(doesObjectExistInternal(sourceS3Type, sourceKeyRelative, sourceVersionId)
                .filter(exists -> exists)
                .switchIfEmpty(Single.error(keyRelativeNotFoundException(sourceKeyRelative)))
                .flatMap(exists -> hasAccess(sourceS3Type, sourceKeyRelative, sourceVersionId))
                .filter(access -> access)
                .switchIfEmpty(Single.error(
                        accessDeniedException("User does not have access to copy the source object")))
                .flatMap(access -> copyObjectInternal(sourceS3Type, sourceKeyRelative, sourceVersionId,
                        destinationS3Type, destinationKeyRelative))
                .onErrorResumeNext(ex -> handleExceptionSingle(ex, sourceS3Type, sourceKeyRelative, sourceVersionId)));

        return wrapInMetricsSingle(action, S3MetricsEnum.COPY_OBJECT);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> copyPresignedURLObject(String sourcePresignedUrl, S3TypeEnum destinationS3Type,
                                                            String destinationKeyRelative) {
        contextLogger.debug("Invoked copyPresignedURLObject on S3ClientRx, sourcePresignedUrl:{}, destinationS3Type:{},"
                + " destinationKeyRelative:{} ", sourcePresignedUrl, destinationS3Type, destinationKeyRelative);

        Single<PutObjectResponse> action = authorizeByS3ClientOwner(destinationKeyRelative)
                .andThen(copyPresignedUrlObjectInternal(sourcePresignedUrl,
                destinationS3Type, destinationKeyRelative, true, processNetworkId));

        return wrapInMetricsSingle(action, S3MetricsEnum.COPY_PRESIGNED_URL_OBJECT);
    }

    /**
     * {@inheritDoc}
     */
    public Single<PutObjectResponse> copyPresignedURLObject(String sourcePresignedUrl,
                                                            S3TypeEnum destinationS3Type,
                                                            String destinationKeyRelative,
                                                            String processNetworkId) {
        contextLogger
                .debug("Invoked copyPresignedURLObject on S3ClientRx, sourcePresignedUrl:{}, destinationS3Type:{},"
                                + " destinationKeyRelative:{}, processNetworkIdParam:{} ",
                        sourcePresignedUrl, destinationS3Type, destinationKeyRelative,
                        processNetworkId);

        if (StringUtils.isEmpty(processNetworkId)) {
            return Single
                    .error(new BadRequestException("processNetworkId cannot be empty"));
        }

        if ((processNetworkId.length() == 1)
                || ('V' == processNetworkId.charAt(0) && !isValidGUID(processNetworkId.substring(1)))
                || ('V' != processNetworkId.charAt(0) && !isValidGUID(processNetworkId))) {
            return Single
                    .error(new BadRequestException(
                            String.format("processNetworkId: %s is incorrect GUID format",
                                    processNetworkId)));
        }


        Single<PutObjectResponse> action = authorizeByS3ClientOwner(destinationKeyRelative)
                .andThen(copyPresignedUrlObjectInternal(sourcePresignedUrl,
                destinationS3Type, destinationKeyRelative, true, processNetworkId));

        return wrapInMetricsSingle(action, S3MetricsEnum.COPY_PRESIGNED_URL_OBJECT);
    }

    private Single<String> getPresignedUrlWithAuthzCheck(S3TypeEnum s3TypeEnum, String keyRelative,
                                                         int signatureDurationInMinutes, S3Options s3Options) {
        return verifyPolicy(PRESIGN_URL_POLICYNAME)
                .filter(b -> b)
                .switchIfEmpty(Single.error(new ForbiddenException("caller is not authorized to run getPresignedUrl")))
                .flatMap(x -> super.getPresignedUrlInternal(s3TypeEnum, keyRelative,
                        signatureDurationInMinutes, s3Options));
    }


    private Single<Boolean> verifyPolicy(String policyName) {
        // if running locally, return true
        if (PropertiesUtils.isLocal()) {
            return Single.just(true);
        }

        if (policyClientRx == null) {
            throw new IllegalStateException("policyClientRx is null but this operation is dependent on it");
        }
        return policyClientRx.verify(policyName);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<byte[]> getPresignedObjectBytes(String presignedUrl) {
        contextLogger.debug(
                String.format("Invoked getPresignedObjectBytes on S3ClientRx, presignedUrl:%s", presignedUrl));

        int maxBufferSize = MAX_BUFFER_SIZE_IN_MB * 1024 * 1024;
        int defaultBufferSize = DEFAULT_BUFFER_SIZE_IN_KB * 1024;
        double bufferToSizeRatio = BUFFER_TO_SIZE_RATIO;

        Single<byte[]> action = Single.fromCallable(() -> {
            URL obj = new URL(presignedUrl);

            HttpURLConnection httpURLConnection = (HttpURLConnection) obj.openConnection();
            httpURLConnection.setRequestMethod("GET");
            try (InputStream inputStream = httpURLConnection.getInputStream()) {
                int size = httpURLConnection.getContentLength();

                var bufferSize = defaultBufferSize;
                if (size * bufferToSizeRatio > maxBufferSize) {
                    bufferSize = maxBufferSize;
                } else if (size * bufferToSizeRatio < defaultBufferSize) {
                    bufferSize = defaultBufferSize;
                } else {
                    bufferSize = (int) Math.round(size * bufferToSizeRatio);
                }
                byte[] data = new byte[bufferSize];
                ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
                int read;
                while ((read = inputStream.readNBytes(data, 0, data.length)) != 0) {
                    outputStream.write(data, 0, read);
                }

                outputStream.flush();
                return outputStream.toByteArray();
            }
        });

        return wrapInMetricsSingle(action, S3MetricsEnum.GET_PRE_SIGNED_OBJECT_AS_BYTES);
    }

    /**
     * {@inheritDoc}
     */
    public Single<HttpResponse<String>> putPresignedObjectBytes(String presignedUrl,
                                                                byte[] bytes) {
        return putPresignedObjectBytes(presignedUrl, bytes, null);
    }

    /**
     * {@inheritDoc}
     */
    public Single<HttpResponse<String>> putPresignedObjectBytes(String presignedUrl,
                                                                byte[] bytes,
                                                                S3PresignedUrlParams s3PresignedUrlParams) {
        contextLogger.debug(
                String.format("Invoked putPresignedObjectBytes on S3ClientRx, presignedUrl:%s", presignedUrl));

        var action =
                authorizeByS3ClientOwner(presignedUrl).andThen(Single.fromCallable(() -> {
                    var httpRequestBuilder = HttpRequest.newBuilder().uri(new URI(presignedUrl))
                            .headers(HTTP_HEADER_X_AMZ_SERVER_SIDE_ENCRYPTION, ServerSideEncryption.AES256.toString())
                            .PUT(HttpRequest.BodyPublishers.ofByteArray(bytes));

                    if (s3PresignedUrlParams != null) {
                        if (StringUtils.isNotEmpty(s3PresignedUrlParams.getContentType())) {
                            httpRequestBuilder.header(HTTP_HEADER_CONTENT_TYPE,
                                    s3PresignedUrlParams.getContentType());
                        }
                        if (StringUtils.isNotEmpty(s3PresignedUrlParams.getContentDisposition())) {
                            httpRequestBuilder.header(HTTP_HEADER_CONTENT_DISPOSITION,
                                    s3PresignedUrlParams.getContentDisposition());
                        }
                    }
                    return httpRequestBuilder.build();
                }).flatMap(request -> {
                    CompletableFuture<HttpResponse<String>> response = HttpClient.newBuilder()
                            .build()
                            .sendAsync(request, HttpResponse.BodyHandlers.ofString());
                    return ScheduledRxUtils.singleFromFuture(response);
                }));

        return wrapInMetricsSingle(action, S3MetricsEnum.PUT_PRE_SIGNED_OBJECT_AS_BYTES);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<CreateMultipartUploadResponse> createMultipartUpload(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.debug("Invoked createMultipartUpload on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty key relative
        if (StringUtils.isEmpty(keyRelative)) {
            return Single.error(emptyKeyRelativeException());
        }

        CompletableFuture<CreateMultipartUploadResponse> response =
                s3AsyncClient.createMultipartUpload(CreateMultipartUploadRequest.builder()
                        .bucket(getBucketByType(s3TypeEnum))
                        .key(generateKey(s3TypeEnum, keyRelative))
                        .build());

        Single<CreateMultipartUploadResponse> action = ScheduledRxUtils.singleFromFuture(response);

        return wrapInMetricsSingle(action, S3MetricsEnum.CREATE_MULTIPART_UPLOAD);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<CompletedPart> uploadPart(S3TypeEnum s3TypeEnum,
                                            String keyRelative,
                                            ByteBuffer buffer,
                                            Integer partNumber,
                                            String uploadId) {
        contextLogger.debug(
                "Invoked uploadPart on S3ClientRx, s3TypeEnum:{}, keyRelative:{}, partNumber:{}, uploadId:{}",
                s3TypeEnum, keyRelative, partNumber, uploadId);

        // handle empty key relative
        if (StringUtils.isEmpty(keyRelative)) {
            return Single.error(emptyKeyRelativeException());
        }

        CompletableFuture<CompletedPart> part =
                s3AsyncClient.uploadPart(UploadPartRequest.builder()
                        .bucket(getBucketByType(s3TypeEnum))
                        .key(generateKey(s3TypeEnum, keyRelative))
                        .uploadId(uploadId)
                        .partNumber(partNumber)
                        .build(), AsyncRequestBody.fromByteBuffer(buffer))
                        .thenApply(response -> CompletedPart.builder()
                                .partNumber(partNumber)
                                .eTag(response.eTag())
                                .build());

        Single<CompletedPart> action = ScheduledRxUtils.singleFromFuture(part);

        return wrapInMetricsSingle(action, S3MetricsEnum.UPLOAD_PART);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<CompleteMultipartUploadResponse> completeMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                           String keyRelative,
                                                                           Collection<CompletedPart> parts,
                                                                           String uploadId) {
        contextLogger.debug(
                "Invoked completeMultipartUpload on S3ClientRx, s3TypeEnum:{}, keyRelative:{}, uploadId:{}",
                s3TypeEnum, keyRelative, uploadId);

        // handle empty key relative
        if (StringUtils.isEmpty(keyRelative)) {
            return Single.error(emptyKeyRelativeException());
        }

        CompleteMultipartUploadRequest completeMultipartUploadRequest =
                CompleteMultipartUploadRequest.builder()
                        .bucket(getBucketByType(s3TypeEnum))
                        .key(generateKey(s3TypeEnum, keyRelative))
                        .uploadId(uploadId)
                        .multipartUpload(CompletedMultipartUpload.builder().parts(parts).build())
                        .build();

        CompletableFuture<CompleteMultipartUploadResponse> response =
                s3AsyncClient.completeMultipartUpload(completeMultipartUploadRequest);

        Single<CompleteMultipartUploadResponse> action = ScheduledRxUtils.singleFromFuture(response);

        return wrapInMetricsSingle(action, S3MetricsEnum.COMPLETE_MULTIPART_UPLOAD);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<AbortMultipartUploadResponse> abortMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                     String keyRelative,
                                                                     String uploadId) {
        contextLogger.debug(
                "Invoked abortMultipartUpload on S3ClientRx, s3TypeEnum:{}, keyRelative:{}, uploadId:{}",
                s3TypeEnum, keyRelative, uploadId);

        // handle empty key relative
        if (StringUtils.isEmpty(keyRelative)) {
            return Single.error(emptyKeyRelativeException());
        }

        AbortMultipartUploadRequest abortMultipartUploadRequest =
                AbortMultipartUploadRequest.builder()
                        .bucket(getBucketByType(s3TypeEnum))
                        .key(generateKey(s3TypeEnum, keyRelative))
                        .uploadId(uploadId)
                        .build();

        CompletableFuture<AbortMultipartUploadResponse> response =
                s3AsyncClient.abortMultipartUpload(abortMultipartUploadRequest);

        Single<AbortMultipartUploadResponse> action = ScheduledRxUtils.singleFromFuture(response);

        return wrapInMetricsSingle(action, S3MetricsEnum.ABORT_MULTIPART_UPLOAD);
    }

    /**
     * Internal method to get modeled object
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return JsonObject
     */
    private Single<JsonObject> getModeledObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative, String versionId) {
        return getObjectInternal(s3TypeEnum, keyRelative, versionId)
                .map(getObjectResponse -> S3Utils.convertGetResponseToJsonObject(contextLogger, getObjectResponse));
    }

    Single<JsonObject> getModeledObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        return getModeledObjectInternal(s3TypeEnum, keyRelative, null);
    }

    private void generateDefaultIdIfIdNotPresent(JsonObject jsonObject, S3TypeEnum s3TypeEnum, String keyRelative) {
        if (!jsonObject.containsKey(ID) || isEmpty(jsonObject.getString(ID))) {
            jsonObject.put(ID, s3TypeEnum + "#" + keyRelative);
        }
    }

    private void initializeDataVersionForCreate(JsonObject jsonObject, S3Options s3Options) {
        if (s3Options != null && s3Options.getEnableOptimisticLocking()) {
            jsonObject.put(DATA_VERSION, 1);
        }
    }

    /**
     * Internal method to put modeled object
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @param update      update
     * @return PutObjectResponse
     */
    Single<PutObjectResponse> putModeledObjectInternal(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            JsonObject originalJsonObject,
            boolean update,
            JsonObject objectFromStore,
            String s3ETag) {
        WorkflowS3Adapter workflowS3Adapter = createWorkflowWorldviewAdapter(s3TypeEnum);
        CommonConditionV1 condition = new CommonConditionV1();
        AtomicBoolean isWorkflowObject = new AtomicBoolean(false);
        var bypassWorkflow = WorldviewWorkflowHelper.bypassWorkflow(dnpContextRx);
        var workflowDataBlob = new WorkflowData();
        if (StringUtils.isEmpty(originalJsonObject.getString(JsonAttributes.WORKFLOW_SUB_STATE))) {
            originalJsonObject.remove(JsonAttributes.WORKFLOW_SUB_STATE);
        }
        JsonObject modifiedJsonObject = originalJsonObject;
        return WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(this.dnpContextRx,
                        modifiedJsonObject, this.redisClient, bypassWorkflow)
                .flatMap(subWorkflowVersionOwner -> {
                    WorkflowState fromState;
                    if (update) {
                        fromState = new WorkflowState()
                                .withBaseState(objectFromStore
                                        .getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                .withSubState(objectFromStore
                                        .getString(JsonAttributes.WORKFLOW_SUB_STATE));
                    } else {
                        fromState = new WorkflowState()
                                .withBaseState(BEGIN_STATE);
                    }
                    condition.withId(modifiedJsonObject.getString("id"))
                            .withData(new Data()
                                    .withObjectType(modifiedJsonObject.getString(JsonAttributes.OBJECT_TYPE))
                                    .withPayloadRef(modifiedJsonObject.toString())
                                    .withToState(new WorkflowState()
                                            .withBaseState(modifiedJsonObject
                                                    .getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                            .withSubState(modifiedJsonObject
                                                    .getString(JsonAttributes.WORKFLOW_SUB_STATE)))
                                    .withFromState(fromState));
                    if (Objects.nonNull(objectFromStore)) {
                        condition.getAdditionalProperties().put(JsonAttributes.TRANSACTION_DETAILS,
                                objectFromStore.getJsonObject(JsonAttributes.TRANSACTION_DETAILS));
                    }
                    condition.getAdditionalProperties().put(ROUTE_OWNER_ID, subWorkflowVersionOwner.getRight());
                    Pair<String, String> subWorkflowAndVersion = Pair.of(
                            subWorkflowVersionOwner.getLeft(), subWorkflowVersionOwner.getMiddle());
                    isWorkflowObject.set(StringUtils.isNotEmpty(subWorkflowAndVersion.getRight()));
                    if (isWorkflowObject.get() && s3ClientOwner != S3ClientOwner.TRACELINK_TWF) {
                        if (update) {
                            return WorldviewWorkflowHelper.processWorkflow(modifiedJsonObject,
                                    this.dnpContextRx, bypassWorkflow, condition, workflowS3Adapter,
                                    this.redisClient, keyRelative, subWorkflowAndVersion, workflowDataBlob)
                                    .toSingleDefault(modifiedJsonObject);
                        } else {
                            return WorldviewWorkflowHelper.beginTransition(modifiedJsonObject.encode().get(),
                                    this.dnpContextRx, bypassWorkflow, condition, this.redisClient,
                                            subWorkflowAndVersion, workflowDataBlob)
                                    .map(transitionedJsonObject -> JsonObject.fromJson(transitionedJsonObject).get());
                        }
                    } else {
                        return Single.just(modifiedJsonObject);
                    }
                })
                .flatMap(jsonObject -> putObjectIntoS3(s3TypeEnum, keyRelative, modifiedJsonObject, update,
                            objectFromStore, jsonObject, s3ETag))
                .flatMap(result -> {
                    if (isWorkflowObject.get()) {
                        return getModeledObjectInternal(s3TypeEnum, keyRelative)
                                .flatMap(writtenJsonObject -> {
                                    workflowS3Adapter.setData(writtenJsonObject);
                                    return WorldviewWorkflowHelper.processTransition(condition, bypassWorkflow,
                                                    dnpContextRx, workflowS3Adapter, redisClient,
                                                    WorldviewWorkflowHelper.getObjectTypeFromJson(dnpContextRx,
                                                            writtenJsonObject), workflowDataBlob, s3ClientOwner)
                                            .map(updatedObject -> Pair.of(result, updatedObject));
                                });
                    } else {
                        return Single.just(Pair.of(result, new JsonObject()));
                    }
                })
                .flatMap(pair -> {
                    if (pair.getRight().getMap().isEmpty()
                            || Objects.equals(pair.getRight().getMap(), modifiedJsonObject.getMap())) {
                        return Single.just(pair.getLeft());
                    } else {
                        return putObjectIntoS3(s3TypeEnum, keyRelative, modifiedJsonObject, update,
                                objectFromStore, pair.getRight(), s3ETag);
                    }
                });

    }

    /**
     * Saves a Json payload into S3 if it's valid.
     *
     * @param s3TypeEnum Bucket type
     * @param keyRelative Key for the object
     * @param originalJsonObject Object changes from request
     * @param update true if an update instead of create
     * @param objectFromStore Object as currently written in datastore
     * @param jsonObject Object changes to save
     * @return PutObjectResponse
     * @throws BadRequestException For invalid request
     */
    private Single<PutObjectResponse> putObjectIntoS3(
            S3TypeEnum s3TypeEnum, String keyRelative, JsonObject originalJsonObject, boolean update,
            JsonObject objectFromStore, JsonObject jsonObject, String s3ETag) throws BadRequestException {
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        String schemaId = getSchemaIdFromJsonObject(jsonObject);
        String subType = getSubtypeFromJsonObject(jsonObject);
        int schemaVersion = getSchemaVersionFromJsonObject(jsonObject);
        AtomicBoolean processNetworkIdExistsInSchema = new AtomicBoolean(false);
        AtomicBoolean currentStateExistsInSchema = new AtomicBoolean(false);
        AtomicReference<String> solutionId = new AtomicReference<>(null);
        AtomicReference<TLCustomizationCache.Customization> customization =
                new AtomicReference<>(null);
        AtomicReference<TLROTSchemaInfoCache.ROTSchemaInfo> rotSchemaInfo =
                new AtomicReference<>(null);
        AtomicReference<PipelineRequestContext> pipelineRequestContext =
                new AtomicReference<>(null);

        FactGenerator.Action actionForContext;
        if (update) {
            actionForContext = FactGenerator.Action.UPDATE;
        } else {
            actionForContext = FactGenerator.Action.CREATE;
        }
        // fetch schemas, models and business rules from Redis
        Timer.Sample customizationSample = Timer.start();
        Single<PutObjectResponse> putObjectResponseSingle =
                preparePipelineRequestContext(fullKey, originalJsonObject, objectFromStore,
                        actionForContext, keyRelative)
                        .map(prc -> {
                            pipelineRequestContext.set(prc);
                            return prc;
                        })
                        .flatMap(pipelineRequestContext1 -> validateSubTypeField(pipelineRequestContext1,
                                contextLogger, clientSchemaManager))
                        .flatMap(prc -> getLatestCustomizationFromRedis(getSolutionId(),
                                schemaId, this.eventClientRx, subType))
                        .map(customizationFromRedis -> {
                            customizationFromRedis.ifPresent(customization::set);
                            return customization;
                        })
                        .flatMap(customizationRef -> getROTSchemaInfo(getSolutionId(), schemaId, subType,
                                customizationRef.get() != null
                                        && customizationRef.get().isPrimaryObjectType(),
                                contextLogger))
                        .map(rotSchemaInfoRedis -> {
                            rotSchemaInfoRedis.ifPresent(rotSchemaInfo::set);
                            return rotSchemaInfo;
                        })
                .doOnSuccess(c -> {
                    recordTimerMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, customizationSample,
                            null);
                    recordCounterMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, null);
                })
                .onErrorResumeNext(e -> {
                    contextLogger.error("Failed to retrieve customizations / ROT from Redis", e);
                    recordTimerMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, customizationSample,
                            e);
                    recordCounterMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, e);
                    return Single.error(e);
                })
                .map(c -> {
                    // check if schema has the processNetworkId
                    Schema schema = clientSchemaManager.getSchema(schemaId, schemaVersion).isEmpty()
                            ? null : clientSchemaManager.getSchema(schemaId, schemaVersion).get();
                    contextLogger.debug("s3AccessControl: schemaId: {}, schemaVersion: {}", schemaId,
                            schemaVersion);
                    if (Objects.nonNull(schema) && Objects.nonNull(schema.getDataNode())
                            && schema.getDataNode().get(PROPERTIES_NODE) != null
                            && schema.getDataNode().get(PROPERTIES_NODE).get(PROCESS_NETWORK_ID) != null) {
                        contextLogger.debug("ProcessNetworkId field is found in schema");
                        processNetworkIdExistsInSchema.set(true);
                    }
                    if (Objects.nonNull(schema) && Objects.nonNull(schema.getDataNode())
                            && schema.getDataNode().get(PROPERTIES_NODE) != null
                            && schema.getDataNode().get(PROPERTIES_NODE).get(CURRENT_STATE) != null) {
                        contextLogger.debug("currentState field is found in schema");
                        currentStateExistsInSchema.set(true);
                    }
                    return validateJsonObject(jsonObject,
                            customization.get() != null
                                    && customization.get().isPrimaryObjectType(),
                            getSolutionId(), subType, update).get();
                }).map(modifiedJsonObject -> {
                    contextLogger.debug("modified json payload {}",modifiedJsonObject);
                    jsonObject.clear().mergeIn(modifiedJsonObject, true);
                    return S3Utils.extractMetadataFromJsonObject(jsonObject);
                }).map(metadata -> {
                    String owningAppName = getOwningAppName(schemaId);
                    //We've faced an issue here by passing subType where base schema changes werent reflected in schema.
                    //hence setting the subtype as null as we're interested only in base schema for access control.
                    String keyToGetSchema = getKeyToFetchSchema(owningAppName, schemaId, null, getSolutionId());
                    Schema schema = fetchSchema(keyToGetSchema, schemaVersion);
                    return filterPartnerNetworkFieldsFromMetadata(metadata, schema);
                }).map(metadata -> S3Utils.transformMetadata(contextLogger, metadata,
                                processNetworkIdExistsInSchema, currentStateExistsInSchema,
                                jsonObject, objectFromStore, update, keyRelative,
                                ownerId, contextualOwner, processNetworkId, getUserId()))
                // get byte array of the object to store on S3
                .flatMap(metadataToS3 -> {
                    if (!hasAccess(keyRelative, metadataToS3, update)) {
                        throw accessDeniedException();
                    }
                    byte[] bytes = jsonObject.toBytes().get();
                    boolean isDeltaCalculationNeeded = isDeltaCalculationNeeded(customization.get(),
                            rotSchemaInfo.get());
                    contextLogger.debug("Delta calculation needed:" + isDeltaCalculationNeeded);
                    FactGenerator.Action action;
                    // if an update operation check for PARTNER_NODE_ID & PROCESS_NETWORK_ID immutability
                    if (update) {
                        action = FactGenerator.Action.UPDATE;
                        // throw an exception if the request has a different PARTNER_NODE_ID
                        //fkPartnerNetworkNodeId can't be modified.
                        String partnerNodeIdInRequest = jsonObject.getJsonObject(DATA_NODE)
                                .getString(PARTNER_NETWORK_NODE_ID);
                        String partnerNodeIdInObject = objectFromStore
                                .getJsonObject(DATA_NODE)
                                .getString(PARTNER_NETWORK_NODE_ID);
                        if ((partnerNodeIdInRequest == null
                                && partnerNodeIdInObject != null)
                                || (StringUtils.isNotEmpty(partnerNodeIdInRequest)
                                && StringUtils.isNotEmpty(partnerNodeIdInObject)
                                && !partnerNodeIdInRequest.equals(partnerNodeIdInObject))) {
                            return Single.error(new BadRequestException(PARTNER_NETWORK_NODE_ID
                                    + " is immutable field and the value of this field has been set"
                                    + " and cannot be updated"));
                        }

                        //fkPartnerNetworkNodeIds once set cannot be removed.
                        JsonArray partnerNodeIdsInRequest = (JsonArray) jsonObject
                                .getJsonObject(DATA_NODE)
                                .getValue(PARTNER_NETWORK_NODE_IDS);
                        JsonArray partnerNodeIdsInObject = (JsonArray) objectFromStore
                                .getJsonObject(DATA_NODE)
                                .getValue(PARTNER_NETWORK_NODE_IDS);
                        if ((partnerNodeIdsInRequest == null
                                && partnerNodeIdsInObject != null)
                                || (partnerNodeIdsInRequest != null
                                && partnerNodeIdsInObject != null
                                && !partnerNodeIdsInRequest
                                .getList()
                                .containsAll(partnerNodeIdsInObject.getList()))) {
                            return Single.error(new BadRequestException(
                                    "Values in the field "
                                            + PARTNER_NETWORK_NODE_IDS
                                            + " once set cannot be removed in a subsequent request"));
                        }
                        // throw an exception if the request has a different PROCESS_NETWORK_ID
                        String processNetworkIdInRequest = jsonObject
                                .getString(PROCESS_NETWORK_ID);
                        String processNetworkIdInObject = objectFromStore
                                .getString(PROCESS_NETWORK_ID);
                        if ((processNetworkIdInRequest == null
                                && processNetworkIdInObject != null)
                                || (StringUtils.isNotEmpty(processNetworkIdInRequest)
                                && StringUtils.isNotEmpty(processNetworkIdInObject)
                                && !processNetworkIdInRequest.equals(processNetworkIdInObject))) {
                            return Single.error(new BadRequestException(PROCESS_NETWORK_ID
                                    + " is immutable field and the value of this field has been set"
                                    + " and cannot be updated"));
                        }
                    } else {
                        action = FactGenerator.Action.CREATE;
                    }
                    // check if delta calculation is needed
                    if (isDeltaCalculationNeeded) {
                        // process the pipeline request -> perform business rule validation
                        // and fact generation
                        S3PresignedToGetRequest presignedUrlGetRequest = S3PresignedToGetRequest
                                .builder()
                                .withKeyRelative(keyRelative)
                                .withS3Type(s3TypeEnum)
                                .withSignatureValidityInMins(5)
                                .build();
                        S3Options options = S3Options.builder().build();
                        return getPreviousObjectUrl(keyRelative, s3TypeEnum, update).flatMap(prevUrl -> {
                            return processPipelineRequest(fullKey, jsonObject, action,
                                    customization.get(), rotSchemaInfo.get(), pipelineRequestContext.get())
                                    .flatMap(contextPack ->
                                            putModeledObjectWithAttachments(dnpContextRx.worldview().s3(),
                                            s3TypeEnum, keyRelative,
                                            bytes,
                                            "application/octet-stream",
                                            metadataToS3,
                                            update, schemaId, subType, jsonObject,
                                                    s3ETag,
                                                    customization.get() != null
                                                            && customization.get().isPrimaryObjectType()
                                                            ).flatMap(response -> {
                                                                String versionId = response.versionId();
                                                                contextLogger.debug("Version: {}", versionId);
                                                                String prevObjUrl;
                                                        //checking versionId for identifying if it's a versioned
                                                        // bucket and prevUrl length to check if it is an update or
                                                        //put request
                                                                if (versionId != null && prevUrl.length() > 0) {
                                                                    prevObjUrl = prevUrl;
                                                                } else {
                                                                    prevObjUrl = null;
                                                                }
                                                                return generatePresignedUrl(presignedUrlGetRequest)
                                                                .flatMap(url -> {
                                                                    var factMessage = contextPack
                                                                            .getPipelineRequestContextList()
                                                                            .stream()
                                                                            .findFirst()
                                                                            .map(PipelineRequestContext
                                                                                    ::getDataMeshFactMessage)
                                                                            .orElse(null);

                                                                    if (!isFactGenerationDisabled()
                                                                            && factMessage != null) {
                                                                        var isLargeObject = contextPack
                                                                                .getPipelineRequestContextList()
                                                                                .stream()
                                                                                .findFirst()
                                                                                .map(PipelineRequestContext
                                                                                        ::getIsLargeObject)
                                                                                .orElse(false);
                                                                        contextLogger.debug("S3ClientRxImpl::"
                                                                                + "isLargeObject:{}",isLargeObject);
                                                                        if (isLargeObject) {
                                                                            var factData = factMessage.getData();
                                                                            factData.setObjectPresignedUrl(url);
                                                                            factData.setUpdatedObject(null);
                                                                            factData.setPreviousobjectPresignedUrl(
                                                                                    prevObjUrl);
                                                                            factMessage.setData(factData);
                                                                        }
                                                                        contextLogger.debug("S3ClientRxImpl"
                                                                                        + "::FactData: {}",
                                                                                factMessage.getData().toString());
                                                                        return publishFactMessageRx(factMessage)
                                                                                .retry(3)
                                                                                .onErrorResumeNext(e ->
                                                                                        factMsgExceptionWrapper(e))
                                                                                .andThen(Single.just(response));
                                                                    }
                                                                    return Single.just(response);
                                                                });
                                                            }));
                        });
                    } else {
                        return putModeledObjectWithAttachments(dnpContextRx.worldview().s3(),
                                s3TypeEnum, keyRelative, bytes,
                                "application/octet-stream",
                                metadataToS3, update, schemaId,
                                subType, jsonObject, s3ETag,
                                customization.get() != null
                                        && customization.get().isPrimaryObjectType())
                                .doOnSuccess(response ->
                                        contextLogger.debug("VersionId: {}", response.versionId()));
                    }
                });

        if (cacheAdapter.getGlobalCacheEnabled() && cacheAdapter.getWvCacheConfig().isEnableS3DataCache()) {
            //To handle the race condition
            //1. Acquire a lock in cache
            //2. Perform put operation in s3
            //3. Invalidate (delete) the cache locked entry (release lock)
            String cacheKey = getCacheKey(s3TypeEnum, keyRelative, LATEST_VERSION_GUID);
            int expiryTime = cacheAdapter.getWvCacheConfig().getCacheWriteLockExpiryTimeS3();
            return lockCacheKey(cacheKey, expiryTime)
                    .flatMap(result -> {
                        Throwable throwable = result.getThrowable();
                        if (Objects.nonNull(throwable)) {
                            contextLogger.error("Failed to lockCacheKey. cacheKey : {}. Failing the API.",
                                    cacheKey);
                            return Single.error(cacheLockException(cacheKey, throwable));
                        }
                        if (update) {
                            //This check is to ensure that only perform update operation
                            // if object exists in s3
                            return doesObjectExistInternal(s3TypeEnum, keyRelative)
                                    .flatMap(isObjectExist -> {
                                        if (!isObjectExist) {
                                            contextLogger.debug("Additional Check for "
                                                    + "doesObjectExistInternal false");
                                            invalidateCacheKey(cacheKey).subscribeOn(Schedulers.io())
                                                    .subscribe();
                                            return Single.error(new Exception("NoSuchKeyException"));
                                        }
                                        return putObjectResponseSingle
                                                .doOnEvent((out, err) -> invalidateCacheKey(cacheKey)
                                                        .subscribeOn(Schedulers.io())
                                                        .subscribe());
                                    });
                        } else {
                            return putObjectResponseSingle
                                    .doOnEvent((out, err) -> invalidateCacheKey(cacheKey)
                                            .subscribeOn(Schedulers.io())
                                            .subscribe());
                        }
                    });
        } else {
            contextLogger.debug("Cache is disabled");
            return putObjectResponseSingle;
        }
    }

    /**
     * Throws throwable when failed to publish fact message
     * @param throwable throwable
     * @return Completable
     */
    public Completable factMsgExceptionWrapper(Throwable throwable) {
        String exMessage = "Failed to publish fact message and hence failing the transaction";
        return Completable
                .fromSingle(Single.error(failedToSendFactMessageException(exMessage, throwable)));
    }

    private Single<String> getPreviousObjectUrl(String keyRelative,S3TypeEnum s3TypeEnum, Boolean update) {
        if (update) {
            return headObject(s3TypeEnum, keyRelative)
                    .map(response -> response.getValueForField("VersionId", String.class).orElse("non-versioned"))
                    .flatMapSingle(versionId -> {
                        if (versionId.equals("non-versioned")) {
                            contextLogger
                                    .info("versionId is null,skipping, keyRelative: {}, s3TypeEnum: {}",
                                            keyRelative, s3TypeEnum);
                            return Single.just("");
                        }
                        S3PresignedToGetRequest request = S3PresignedToGetRequest
                                .builder()
                                .withKeyRelative(keyRelative)
                                .withS3Type(s3TypeEnum)
                                .withSignatureValidityInMins(5)
                                .withVersionId(versionId)
                                .build();
                        //fetch presignedUrl
                        return generatePresignedUrl(request);
                    });
        } else {
            return  Single.just("");
        }
    }

    /***
     * Attachments cache which is part of BaseSchemaManager contains the entries with keys as
     * appName:subType in case subType is part of the request.
     * appName:schemaId in case subType is not part of the request(it will query on schemaId).
     * @param jsonObject jsonObject from request.
     * @return cache key.
     */
    private String getAttachmentsCacheKey(JsonObject jsonObject) {
        String cacheKey = "";
        String schemaId = jsonObject.getString(SCHEMA_ID);
        if (jsonObject.containsKey(SUBTYPE)
                && StringUtils.isNotEmpty(jsonObject.getString(SUBTYPE))) {
            cacheKey = schemaId.split(":")[0]
                    + ":" + jsonObject.getString(SUBTYPE);
        } else {
            cacheKey = schemaId;
        }
        return cacheKey;
    }

    /**
     * internal implementation (should be used for internal calls)
     *
     * @param s3TypeEnum      s3TypeEnum
     * @param keyRelative     keyRelative
     * @param bytes           payload
     * @param contentEncoding contentEncoding
     * @param metadata        metadata
     * @param update          is an update operation
     * @return {@code Single<PutObjectResponse>}
     */
    private Single<PutObjectResponse> putModeledObjectWithAttachments(
            S3ClientRx s3ClientRx,
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            byte[] bytes,
            String contentEncoding,
            Map<String, String> metadata,
            Boolean update,
            String schemaId,
            String subType,
            JsonObject jsonObject,
            String s3ETag,
            boolean isPrimaryObjectType) throws Exception {

        Boolean isDocument = jsonObject.getJsonObject("data").containsKey("documentDetails");
        AtomicReference<List<Pair<String, RftFileAttachment>>> attachmentsFieldsList =
                new AtomicReference<>(new ArrayList<>());
        if (isDocument) {
            String absoluteField = "/data/documentDetails/document";
            String document = jsonObject.getJsonObject("data")
                    .getJsonObject("documentDetails")
                    .getString("document");

            RftVersionedFileAttachment extendedAttachment = null;
            try {
                JsonNode jsonNode = objectMapper.readTree(document);
                extendedAttachment = objectMapper.convertValue(jsonNode, RftVersionedFileAttachment.class);
            } catch (Exception ex) {
                contextLogger.debug("Ignore field when trying to convert to RFTFileAttachmentExtended: {}",
                        absoluteField, ex);
            }

            if (extendedAttachment != null) {
                contextLogger.debug("collectAttachmentsFromJsonObject at path: {}", absoluteField);

                // Since RftVersionedFileAttachment extends RftFileAttachment, we can safely cast
                attachmentsFieldsList.set(
                        List.of(Pair.of(absoluteField, (RftFileAttachment) extendedAttachment))
                );
            }

            return proceedWithTaggingAndPutObject(
                    jsonObject,
                    attachmentsFieldsList.get(),
                    s3TypeEnum,
                    keyRelative,
                    contentEncoding,
                    metadata,
                    update,
                    s3ETag
            );

        } else {
            return TLRedisClientRegistry.getProvider().getClient()
                    .flatMap(tlRedisClient -> {
                        ROTProperties rotProperties = null;
                        if (isPrimaryObjectType) {
                            rotProperties = SchemaUtils
                                    .getDefaultValuesAndRftAttachments(getSolutionId(),
                                            tlRedisClient,
                                            contextLogger, subType, tlrotSchemaInfoCache, schemaId);
                        }

                        if (rotProperties != null && !rotProperties.getAttachmentFields().isEmpty()) {
                            attachmentsFieldsList.set(collectFileAttachmentFields(jsonObject, contextLogger));
                        }

                        return proceedWithTaggingAndPutObject(jsonObject, attachmentsFieldsList.get(), s3TypeEnum,
                                keyRelative,
                                contentEncoding, metadata, update, s3ETag);
                    });
        }
    }

    private Single<PutObjectResponse> proceedWithTaggingAndPutObject(JsonObject jsonObject, List<Pair<String,
                                                     RftFileAttachment>> attachments,
                                                     S3TypeEnum s3TypeEnum,
                                                     String keyRelative, String contentEncoding,
                                                     Map<String, String> metadata,
                                                     Boolean update,
                                                     String s3ETag) throws Exception {

        contextLogger.debug(() -> "attachmentsFieldsList: " + attachments.stream()
                .map(Pair::getLeft)
                .collect(Collectors.joining(", ")));

        return Gen2WVFileOperationsUtils
                .updateTags(jsonObject, ((WorldviewClientRxImpl) dnpContextRx.worldview()).getRawS3Client(),
                        attachments, contextLogger)
                .flatMap(taggingResult ->
                        putObjectInternal(s3TypeEnum, keyRelative,
                                jsonObject.toBytes().get(), contentEncoding, metadata, update, s3ETag)
                                .doOnError(err -> dnpContextRx.log().error("Something went "
                                        + "wrong while persisting object to S3", err)))
                .onErrorResumeNext(err -> {
                    if (!(err instanceof IllegalStateException
                            && err.getMessage().contains("The file attachment does not exist in S3:"))) {
                        return rollBackTags(((WorldviewClientRxImpl) dnpContextRx.worldview())
                                .getRawS3Client(), attachments, contextLogger)
                                .flatMap(rollbackResponse -> Single.error(err));
                    }
                    return Single.error(err);
                });
    }

    /**
     * internal implementation (should be used for internal calls)
     *
     * @param s3TypeEnum      s3TypeEnum
     * @param keyRelative     keyRelative
     * @param bytes           payload
     * @param contentEncoding contentEncoding
     * @param metadata        metadata
     * @param update          is an update operation
     * @return {@code Single<PutObjectResponse>}
     */
    private Single<PutObjectResponse> putObjectInternal(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            byte[] bytes,
            String contentEncoding,
            Map<String, String> metadata,
            Boolean update,
            String s3ETag) {

        // prepare the request
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                .serverSideEncryption(ServerSideEncryption.AES256)
                .bucket(bucket)
                .key(fullKey)
                .contentLength((long) bytes.length)
                .contentEncoding(contentEncoding)
                .metadata(metadata);

        boolean s3ETagCheckToBePerformed = update && s3ETag != null && !s3ETag.isEmpty();
        if (s3ETagCheckToBePerformed) {
            contextLogger.debug("putObjectInternal adding eTag check for update S3 request. keyRelative: {}, "
                            + "s3ETag: {}", keyRelative, s3ETag);
            builderRequest.overrideConfiguration(o -> o.putHeader("If-Match", s3ETag));
        }

        // handle server side encryption
        String bucketType = StringUtils.substringAfterLast(bucket, "-");
        if (bucketMap.get(bucketType).getServerSideEncryption()) {
            builderRequest.serverSideEncryption(ServerSideEncryption.AES256);
        }

        // build and execute the request
        PutObjectRequest request = builderRequest.build();
        RequestBody body = RequestBody.fromBytes(bytes);

        CompletableFuture<PutObjectResponse> response =
                s3AsyncClient.putObject(request, AsyncRequestBody.fromBytes(bytes));
        return ScheduledRxUtils.singleFromFuture(response)
                .onErrorResumeNext(throwable -> {
                    if (s3ETagCheckToBePerformed
                            && throwable.getCause() instanceof S3Exception) {
                        S3Exception s3Ex = (S3Exception) throwable.getCause();
                        if (s3Ex.statusCode() == 412) {
                            String message = String.format("OptimisticLockingException: The provided "
                                    + "eTag [%s] does not "
                                    + "match the current version of the object. Please retry with the "
                                    + "correct or updated eTag. [key: %s]", s3ETag, keyRelative);
                            return Single.error(new OptimisticLockingException(message, s3Ex));
                        }
                    }
                    return Single.error(throwable);
                });
    }


    /**
     * internal implementation (should be used for internal calls)
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return {@code Single<Boolean>}
     */
    private Single<Boolean> deleteObjectInternal(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            Map<String, String> metadata) {

        boolean isModeledObject = metadata.containsKey(JsonAttributes.SCHEMA_ID);
        return (isModeledObject
                ? deleteModeledObjectInternal(s3TypeEnum, keyRelative)
                : deleteUnmodeledObjectInternal(s3TypeEnum, keyRelative))
                .map(deleteObjectResponse -> {
                    contextLogger.debug("Successfully deleted object with key: {}", keyRelative);
                    return true;
                }).onErrorResumeNext(e -> {
                    contextLogger.debug("Failed to deleted object with key: {}", keyRelative, e);
                    return Single.error(e);
                });
    }

    private Single<DeleteObjectResponse> deleteModeledObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);

        DeleteObjectRequest request = DeleteObjectRequest.builder()
                .bucket(bucket)
                .key(fullKey)
                .build();

        AtomicReference<JsonObject> objectFromStore = new AtomicReference<>(null);
        AtomicReference<TLCustomizationCache.Customization> customization =
                new AtomicReference<>(null);
        AtomicReference<PipelineRequestContext> pipelineRequestContext =
                new AtomicReference<>(null);

        var deleteObjectResponseSingle = getModeledObjectInternal(s3TypeEnum, keyRelative).flatMap(objectFromS3 -> {
            objectFromStore.set(objectFromS3);
            String schemaId = getSchemaIdFromJsonObject(objectFromStore.get());
            String subType = getSubtypeFromJsonObject(objectFromStore.get());
            // fetch schemas, models and business rules from Redis
            Timer.Sample customizationSample = Timer.start();
            return preparePipelineRequestContext(fullKey, new JsonObject(), objectFromStore.get(),
                    FactGenerator.Action.DELETE, keyRelative)
                    .map(prc -> {
                        pipelineRequestContext.set(prc);
                        return prc;
                    }).flatMap(prc ->
                            getLatestCustomizationFromRedis(getSolutionId(), schemaId, eventClientRx, subType))
                    .map(customizationFromRedis -> {
                        customizationFromRedis.ifPresent(customization::set);
                        return customization;
                    })
                    .doOnSuccess(c -> {
                        recordTimerMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, customizationSample, null);
                        recordCounterMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, null);
                    })
                    .onErrorResumeNext(e -> {
                        contextLogger.error("Failed to retrieve customizations from Redis", e);
                        recordTimerMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, customizationSample, e);
                        recordCounterMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, e);
                        return Single.error(e);
                    })
                    .flatMap(c -> {
                        if (isDeltaCalculationNeeded(customization.get(), null)) {
                            return processPipelineRequest(fullKey, new JsonObject(),
                                    FactGenerator.Action.DELETE, customization.get(), null,
                                    pipelineRequestContext.get())
                                    .flatMap(contextPack -> {
                                        var factMessage = contextPack.getPipelineRequestContextList().stream()
                                                .filter(context -> context.getDataMeshFactMessage() != null)
                                                .findFirst()
                                                .map(PipelineRequestContext::getDataMeshFactMessage)
                                                .orElse(null);
                                        if (isFactGenerationDisabled() || factMessage == null) {
                                            contextLogger
                                                    .info("Fact generation is disabled or fact message is null");
                                            return ScheduledRxUtils
                                                    .singleFromFuture(s3AsyncClient.deleteObject(request));
                                        } else {
                                            return publishFactMessageRx(factMessage)
                                                    .onErrorResumeNext(e -> {
                                                        contextLogger.error("Failed to publish fact message"
                                                                + ", error = " + e.getMessage(), e);
                                                        if (skipFailingTxInCaseOfErrorsWhileFactGeneration()) {
                                                            return Completable.fromSingle(
                                                                    ScheduledRxUtils.singleFromFuture(
                                                                            s3AsyncClient.deleteObject(request)));
                                                        } else {
                                                            return Completable.fromSingle(Single.error(
                                                                    failedToSendFactMessageException(
                                                                            "Failed to publish fact "
                                                                                    + "message and hence failing "
                                                                                    + "the transaction", e)));
                                                        }
                                                    })
                                                    .andThen(ScheduledRxUtils.singleFromFuture(
                                                            s3AsyncClient.deleteObject(request)));
                                        }
                                    });
                        } else {
                            return ScheduledRxUtils.singleFromFuture(s3AsyncClient.deleteObject(request));
                        }
                    });
        });

        if (cacheAdapter.getGlobalCacheEnabled() && cacheAdapter.getWvCacheConfig().isEnableS3DataCache()) {
            //To handle the race condition
            //1. Acquire a lock in cache
            //2. Perform delete operation in s3
            //3. Invalidate (delete) the cache locked entry (release lock)
            String cacheKey = getCacheKey(s3TypeEnum, keyRelative, LATEST_VERSION_GUID);
            int expiryTime = cacheAdapter.getWvCacheConfig().getCacheWriteLockExpiryTimeS3();
            return lockCacheKey(cacheKey, expiryTime)
                    .flatMap(result -> {
                        Throwable throwable = result.getThrowable();
                        if (Objects.nonNull(throwable)) {
                            contextLogger.error("Failed to lockCacheKey. cacheKey : {}. Failing the API",
                                    cacheKey);
                            return Single.error(cacheLockException(cacheKey, throwable));
                        }
                        return deleteObjectResponseSingle
                                .doOnEvent((out, err) -> invalidateCacheKey(cacheKey)
                                        .subscribeOn(Schedulers.io())
                                        .subscribe());
                    });
        } else {
            contextLogger.debug("Cache is disabled");
            return deleteObjectResponseSingle;
        }
    }

    private Single<DeleteObjectResponse> deleteUnmodeledObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);

        DeleteObjectRequest request = DeleteObjectRequest.builder()
                .bucket(bucket)
                .key(fullKey)
                .build();

        return ScheduledRxUtils.singleFromFuture(s3AsyncClient.deleteObject(request));
    }


    /**
     * internal implementation (should be used for internal calls)
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return {@code Single<Boolean>}
     */
    private Single<DeleteObjectResponse> deleteObjectInternalV2(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            Map<String, String> metadata,
            String versionId) {

        boolean isModeledObject = metadata.containsKey(JsonAttributes.SCHEMA_ID);
        return (isModeledObject
                ? deleteModeledObjectInternalV2(s3TypeEnum, keyRelative, versionId)
                : deleteUnmodeledObjectInternalV2(s3TypeEnum, keyRelative, versionId))
                .doOnError(e -> {
                    contextLogger.debug("Failed to deleted object with key: {}", keyRelative, e);
                });
    }

    private Single<DeleteObjectResponse> deleteObjectInternalV2(
            S3TypeEnum s3TypeEnum, String keyRelative, Map<String, String> metadata) {
        return deleteObjectInternalV2(s3TypeEnum, keyRelative, metadata, null);
    }

    private Single<DeleteObjectResponse> deleteModeledObjectInternalV2(
            S3TypeEnum s3TypeEnum, String keyRelative, String versionId) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);

        DeleteObjectRequest.Builder builder = DeleteObjectRequest.builder()
                .bucket(bucket)
                .key(fullKey);

        if (StringUtils.isNotEmpty(versionId)) {
            builder.versionId(versionId);
        }

        AtomicReference<JsonObject> objectFromStore = new AtomicReference<>(null);
        AtomicReference<TLCustomizationCache.Customization> customization =
                new AtomicReference<>(null);
        AtomicReference<PipelineRequestContext> pipelineRequestContext =
                new AtomicReference<>(null);

        AtomicBoolean deletingADeleteMarker = new AtomicBoolean(false);

        // if versionId is a deleteMarker, get the latest object version
        Single<JsonObject> getModeledObjectMaybe = StringUtils.isNotEmpty(versionId)
                ? isADeleteMarker(s3TypeEnum, keyRelative, versionId)
                .flatMap(deleteMarker -> {
                    if (deleteMarker) {
                        deletingADeleteMarker.set(deleteMarker);
                        return getLatestVersion(s3TypeEnum, keyRelative)
                                .flatMap(latestVersionId ->
                                        getObjectFromStore(s3TypeEnum, keyRelative, latestVersionId));
                    } else {
                        return getObjectFromStore(s3TypeEnum, keyRelative, versionId);
                    }
                })
                : getModeledObjectInternal(s3TypeEnum, keyRelative);

        contextLogger.debug("deletingADeleteMarker: {}", deletingADeleteMarker.get());

        Single<DeleteObjectResponse> deleteObjectResponseSingle = getModeledObjectMaybe.flatMap(objectFromS3 -> {
            objectFromStore.set(objectFromS3);
            String schemaId = getSchemaIdFromJsonObject(objectFromStore.get());
            String subType = getSubtypeFromJsonObject(objectFromStore.get());
            // fetch schemas, models and business rules from Redis
            Timer.Sample customizationSample = Timer.start();
            return (deletingADeleteMarker.get()
                    ? preparePipelineRequestContext(fullKey, objectFromStore.get(), new JsonObject(),
                    FactGenerator.Action.CREATE, keyRelative)
                    : preparePipelineRequestContext(fullKey, new JsonObject(), objectFromStore.get(),
                    FactGenerator.Action.DELETE, keyRelative))
                    .map(prc -> {
                        pipelineRequestContext.set(prc);
                        return prc;
                    })
                    .flatMap(prc -> getLatestCustomizationFromRedis(getSolutionId(), schemaId, eventClientRx, subType))
                    .map(customizationFromRedis -> {
                        customizationFromRedis.ifPresent(customization::set);
                        return customization;
                    })
                    .doOnSuccess(c -> {
                        recordTimerMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, customizationSample, null);
                        recordCounterMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, null);
                    })
                    .onErrorResumeNext(e -> {
                        contextLogger.error("Failed to retrieve customizations from Redis", e);
                        recordTimerMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, customizationSample, e);
                        recordCounterMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, e);
                        return Single.error(e);
                    })
                    .flatMap(c -> {
                        if (isDeltaCalculationNeeded(customization.get(), null)) {
                            return (deletingADeleteMarker.get()
                                    ? processPipelineRequest(fullKey, objectFromStore.get(),
                                    FactGenerator.Action.CREATE, customization.get(), null,
                                    pipelineRequestContext.get())
                                    : processPipelineRequest(fullKey, new JsonObject(),
                                    FactGenerator.Action.DELETE, customization.get(), null,
                                    pipelineRequestContext.get()))
                                    .flatMap(contextPack -> {
                                        var factMessage = contextPack.getPipelineRequestContextList().stream()
                                                .filter(context -> context.getDataMeshFactMessage() != null)
                                                .findFirst()
                                                .map(PipelineRequestContext::getDataMeshFactMessage)
                                                .orElse(null);
                                        if (isFactGenerationDisabled() || factMessage == null) {
                                            contextLogger
                                                    .info("Fact generation is disabled or fact message is null");
                                            return ScheduledRxUtils
                                                    .singleFromFuture(s3AsyncClient.deleteObject(builder.build()));
                                        } else {
                                            return publishFactMessageRx(factMessage)
                                                    .onErrorResumeNext(e -> {
                                                        contextLogger.error("Failed to publish fact message"
                                                                + ", error = " + e.getMessage(), e);
                                                        if (skipFailingTxInCaseOfErrorsWhileFactGeneration()) {
                                                            return Completable.fromSingle(
                                                                    ScheduledRxUtils.singleFromFuture(
                                                                            s3AsyncClient
                                                                                    .deleteObject(builder.build())));
                                                        } else {
                                                            return Completable.fromSingle(Single.error(
                                                                    failedToSendFactMessageException("Failed to "
                                                                            + "publish fact message and hence failing "
                                                                            + "the transaction", e)));
                                                        }
                                                    })
                                                    .andThen(ScheduledRxUtils.singleFromFuture(
                                                            s3AsyncClient.deleteObject(builder.build())));
                                        }
                                    });
                        } else {
                            return ScheduledRxUtils.singleFromFuture(s3AsyncClient.deleteObject(builder.build()));
                        }
                    });
        });

        if (cacheAdapter.getGlobalCacheEnabled() && cacheAdapter.getWvCacheConfig().isEnableS3DataCache()) {
            // invalidate the cache keys and then perform delete
            // 1. cacheKey of the versioned object if versionId is not empty and
            // 2. cacheKey of the latest version of the object (i.e, versionId = LATEST_VERSION_GUID)
            List<String> cacheKeys = new ArrayList<>();
            if (StringUtils.isNotEmpty(versionId)) {
                cacheKeys.add(getCacheKey(s3TypeEnum, keyRelative, versionId));
            }
            cacheKeys.add(getCacheKey(s3TypeEnum, keyRelative, LATEST_VERSION_GUID));
            //To handle the race condition
            //1. Acquire a lock in cache for multiple keys
            //2. Perform delete operation in s3
            //3. Invalidate (delete) the cache locked entries (release lock)
            return lockCacheKeys(cacheKeys).toList()
                    .flatMap(results -> {
                        for (var result : results) {
                            String cacheKey = result.getEffectiveKey();
                            Throwable throwable = result.getThrowable();
                            if (Objects.nonNull(throwable)) {
                                contextLogger.error("Failed to lockCacheKeys. cacheKey : {}. Failing the API",
                                        cacheKey);
                                return Single.error(cacheLockException(cacheKey, throwable));
                            }
                        }
                        return deleteObjectResponseSingle.doOnEvent((out, err) ->
                                invalidateCacheKeys(cacheKeys).toList()
                                        .doOnEvent((resultList, error) -> {
                                            resultList.stream().forEach(result -> {
                                                if (result.getSuccess()) {
                                                    contextLogger.info("Cache invalidated at {}",
                                                            new Date().getTime());
                                                } else {
                                                    contextLogger.error("Cache invalidation failed: {}",
                                                            result.getThrowable().getMessage(), result.getThrowable());
                                                }
                                            });
                                        }).subscribeOn(Schedulers.io()).subscribe());
                    });
        } else {
            contextLogger.debug("Cache is disabled");
            return deleteObjectResponseSingle;
        }

    }

    private Single<DeleteObjectResponse> deleteModeledObjectInternalV2(S3TypeEnum s3TypeEnum, String keyRelative) {
        return deleteModeledObjectInternalV2(s3TypeEnum, keyRelative, null);
    }


    private Single<DeleteObjectResponse> deleteUnmodeledObjectInternalV2(
            S3TypeEnum s3TypeEnum, String keyRelative, String versionId) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);

        DeleteObjectRequest.Builder builder = DeleteObjectRequest.builder()
                .bucket(bucket)
                .key(fullKey);

        if (StringUtils.isNotEmpty(versionId)) {
            builder.versionId(versionId);
        }

        return ScheduledRxUtils.singleFromFuture(s3AsyncClient.deleteObject(builder.build()));
    }

    private Single<DeleteObjectResponse> deleteUnmodeledObjectInternalV2(S3TypeEnum s3TypeEnum, String keyRelative) {
        return deleteUnmodeledObjectInternalV2(s3TypeEnum, keyRelative, null);
    }

    /**
     * Change the owner and contextual owner of this header to a different company ID
     *
     * @param ownerToBe the owner ID to switch to
     */
    public void changeOwnerId(String ownerToBe) {
        ownerId = ownerToBe;
        contextualOwner = ownerToBe;
    }

    /**
     * Change the owner and contextual owner of this header to a different company ID
     *
     * @param contextualOwnerToBe the owner ID to switch to
     */
    public void changeContextualOwnerId(String contextualOwnerToBe) {
        contextualOwner = contextualOwnerToBe;
    }

    private Single<JsonObject> getObjectFromStore(S3TypeEnum s3TypeEnum, String keyRelative, String versionId) {
        Timer.Sample sample = Timer.start();
        return getModeledObjectInternal(s3TypeEnum, keyRelative, versionId)
                .doOnSuccess(jsonObject -> {
                    recordTimerMetricData(S3MetricsEnum.GET_STORED_DATA_FROM_S3, sample, null);
                    recordCounterMetricData(S3MetricsEnum.GET_STORED_DATA_FROM_S3, null);
                })
                .doOnError(e -> {
                    contextLogger.debug("Failed to get getObjectFromStore. s3Type:{}, keyRelative:{}, versionId:{}",
                            s3TypeEnum, keyRelative, versionId);
                    recordTimerMetricData(S3MetricsEnum.GET_STORED_DATA_FROM_S3, sample, e);
                    recordCounterMetricData(S3MetricsEnum.GET_STORED_DATA_FROM_S3, e);
                });
    }

    private Single<JsonObject> getObjectFromStore(S3TypeEnum s3TypeEnum, String keyRelative) {
        return getModeledObjectInternal(s3TypeEnum, keyRelative, null);
    }

    private Maybe<Integer> getMaxKeysToList(S3Options s3Options) {
        return Maybe.fromCallable(() -> {
            int maxKeysToList = 1000; // default value
            if (s3Options != null) {
                int maxKeysFromS3Options = s3Options.getMaxKeysToList() == 0 ? 1000 : s3Options.getMaxKeysToList();
                if (maxKeysFromS3Options > 0 && maxKeysFromS3Options <= 1000) {
                    maxKeysToList = maxKeysFromS3Options;
                } else {
                    throw new BadRequestException("Invalid maxKeysToList passed in S3Options. Please provide "
                            + "a value between 1 and 1000");
                }
            }
            return maxKeysToList;
        });
    }

    @Override
    public Maybe<String> getUnmodeledObjectAsBase64Encoded(S3TypeEnum type, String keyRelative, S3Options s3Options) {
        Maybe<byte[]> action = getUnmodeledObjectAsBytes(type, keyRelative, s3Options);
        Maybe<String> result = action.map(byteArray -> Base64.getEncoder().encodeToString(byteArray));
        return wrapInMetricsMaybe(result, S3MetricsEnum.GET_UNMODELED_OBJECT_AS_BASE64_ENCODED);

    }

    @Override
    public Single<PutObjectResponse> putUnmodeledObjectAsBase64Encoded(S3TypeEnum s3TypeEnum, String keyRelative,
                                                                       String base64EncodedString,
                                                                       S3Options s3Options) {
        byte[] byteArray = Base64.getDecoder().decode(base64EncodedString);
        Single<PutObjectResponse> action = authorizeByS3ClientOwner(keyRelative)
                .andThen(putUnmodeledObjectAsBytes(s3TypeEnum, keyRelative, byteArray, s3Options));
        return wrapInMetricsSingle(action, S3MetricsEnum.PUT_UNMODELED_OBJECT_AS_BASE64_ENCODED);
    }

    @Override
    public Single<PutObjectResponse> updateUnmodeledObjectAsBase64Encoded(S3TypeEnum s3TypeEnum,
                                                                          String keyRelative,
                                                                          String base64EncodedString,
                                                                          S3Options s3Options) {
        byte[] bytes = Base64.getDecoder().decode(base64EncodedString);
        Single<PutObjectResponse> action = authorizeByS3ClientOwner(keyRelative)
                .andThen(updateUnmodeledObjectAsBytes(s3TypeEnum, keyRelative, bytes, s3Options));
        return wrapInMetricsSingle(action, S3MetricsEnum.UPDATE_UNMODELED_OBJECT_AS_BASE64_ENCODED);
    }

    @Override
    public Single<String> getPresignedObjectAsBase64Encoded(String presignedUrl) {
        Single<byte[]> bytesAction = getPresignedObjectBytes(presignedUrl);
        Single<String> base64Action = bytesAction.map(bytes -> Base64.getEncoder().encodeToString(bytes));
        return wrapInMetricsSingle(base64Action, S3MetricsEnum.GET_PRE_SIGNED_OBJECT_AS_BASE64_ENCODED);
    }

    private Single<CacheInvalidator.Result> lockCacheKey(String cacheKey, int expiryTime) {
        contextLogger.debug("Attempting to acquire lock on cache key {}, "
                + "with expiry time for locking {}", cacheKey, expiryTime);
        return cacheAdapter.getCacheInvalidator()
                .lockKey(cacheAdapter.getMemcachedClient(), cacheKey, expiryTime);
    }

    private Observable<CacheInvalidator.Result> lockCacheKeys(List<String> cacheKeys) {
        int expiryTime = cacheAdapter.getWvCacheConfig().getCacheWriteLockExpiryTimeS3();
        contextLogger.debug("expiry time from configMap:" + expiryTime);
        return cacheAdapter.getCacheInvalidator()
                .lockKeys(cacheAdapter.getMemcachedClient(), cacheKeys, expiryTime);
    }

    private Single<CacheInvalidator.Result> invalidateCacheKey(String cacheKey) {
        return cacheAdapter.getCacheInvalidator()
                .invalidateKey(cacheAdapter.getMemcachedClient(), cacheKey)
                .doOnSuccess(r -> contextLogger.debug("Cache invalidated for cacheKey {} at {}",
                        cacheKey, new Date().getTime()))
                .doOnError(r ->
                        contextLogger.debug(String.format("Cache invalidation failed for cacheKey {} "
                                        + "with error {}", cacheKey, r.getMessage()), r));
    }

    private Observable<CacheInvalidator.Result> invalidateCacheKeys(List<String> cacheKeys) {
        return cacheAdapter.getCacheInvalidator()
                .invalidateKeys(cacheAdapter.getMemcachedClient(), cacheKeys);
    }

    private S3ObjectLoader createDataLoader() {
        return new S3ObjectLoader(cacheAdapter.getWvCacheConfig()) {
            @Override
            public Single<LoadedData> load(Set<String> keys) {
                contextLogger.debug("DataLoader: getting {} records from db", keys.size());
                return Single.fromCallable(() -> keys.iterator().next())
                        .flatMapMaybe(key -> getModeledObjectWithFullKeyWithVersion(key)
                                .defaultIfEmpty(new JsonObject())
                                .map(s3Object -> {
                                    if (s3Object.isEmpty()) {
                                        return new LoadedData(Collections.emptyMap(), Collections.emptyMap());
                                    } else {
                                        String schemaId = s3Object.getString(SCHEMA_ID);
                                        return new LoadedData(Map.of(key, s3Object.toString()), Map.of(key, schemaId));
                                    }
                                }))
                        .toSingle();
            }
        };
    }

    /*
     * Creates a worldview client to read an existing object
     */
    protected WorkflowS3Adapter createWorkflowWorldviewAdapter(S3TypeEnum s3TypeEnum) {
        return new WorkflowS3Adapter(s3TypeEnum) {
            @Override
            public Single<String> readWorkflowObject(String objectIdentifier) {
                return getModeledObject(s3TypeEnum, objectIdentifier)
                        .toSingle(JsonObject.fromJson(WorldviewWorkflowHelper.getBeginStateJson()).get())
                        .map(JsonObject::toString);
            }

            @Override
            public String getWrittenPayload(CommonConditionV1 condition) {
                var jsonObjectString = jsonObject.toString();
                if (jsonObjectString.contains(condition.getId())) {
                    return jsonObjectString;
                } else {
                    throw new NoSuchElementException("No value in record present for workflow condition:"
                            + condition.getId());
                }
            }
        };
    }

    @Override
    public Single<DeleteObjectResponse> deleteModeledObject(String id, S3Options s3Options) {

        return getS3BucketTypeAndKeyRelative(id)
                .toSingle()
                .flatMap(bucketAndKeyRelativePair ->
                        deleteObjectV2(S3TypeEnum.valueOf(bucketAndKeyRelativePair.getLeft()),
                                bucketAndKeyRelativePair.getRight(), s3Options));
    }

    @Override
    public Single<PutObjectResponse> upsertModeledObject(S3TypeEnum s3TypeEnum,
                                                         String keyRelative,
                                                         JsonObject jsonObject,
                                                         S3Options s3Options) {

        contextLogger.debug("Invoked upsertModeledObject on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        if (isEmpty(keyRelative)) {
            return Single.error(emptyKeyRelativeException());
        }

        String versionId = getVersionId(s3TypeEnum, s3Options);
        generateDefaultIdIfIdNotPresent(jsonObject, s3TypeEnum, keyRelative);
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
                .andThen(Single.defer(() -> upsertModeledObjectHelper(s3TypeEnum, keyRelative, jsonObject, s3Options)))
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
     * Creates or Replaces the modeled JSON object in Amazon S3 and opensearch under the specified s3Type/indexType
     * and keyRelative.
     *
     * @param s3TypeEnum          S3 bucket type
     * @param keyRelative         message specific suffix string to be appended to keyPrefix
     * @param jsonObject          The input object containing both metadata and data to be uploaded to Amazon S3/OS.
     * @param s3Options           The {@link S3Options} object built using the {@link S3Options.Builder}
     *                             containing optional information
     * @param elasticsearchClientRx elasticsearchClientRx
     * @param esIndexTypeEnum esIndexTypeEnum
     * @return A Single {@link PutObjectResponse} object containing the information returned by
     *      Amazon S3 for the newly created object.
     */
    public Single<PutObjectResponse> upsertModeledObjectTLS3(S3TypeEnum s3TypeEnum,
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

        String versionId = getVersionId(s3TypeEnum, s3Options);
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
                                                                JsonObject jsonObject, S3Options s3Options) {
        return doesObjectExistInternal(s3TypeEnum, keyRelative)
                .flatMap(exists -> {
                    if (exists) {
                        return getObjectMetadata(s3TypeEnum, keyRelative)
                                .map(metadata -> {
                                    boolean hasAccess = hasAccess(keyRelative, metadata, true);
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
                                .flatMap(objectFromStore -> authorizeByS3ClientOwner(jsonObject, objectFromStore,
                                        WorldviewWorkflowHelper.S3WriteOperation.UPDATE, keyRelative)
                                        .flatMap(authorizedJsonObject ->
                                                putModeledObjectInternal(s3TypeEnum, keyRelative, jsonObject,
                                                        true, objectFromStore, null)));
                    } else {
                        s3FileToBeCheckedOnOldPath.remove(keyRelative);
                        initializeDataVersionForCreate(jsonObject, s3Options);
                        return putModeledObjectInternal(s3TypeEnum, keyRelative, jsonObject,
                                false, null, null);
                    }
                });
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
                                    boolean hasAccess = hasAccess(keyRelative, metadata, true);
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
                    //Point 2 check doucment details presence in schema
                    if (isDocument) {
                        String status = null;
                        String s3ObjectReferenceAlreadySaved = null;
                        if (Objects.nonNull(objectFromStore) && Objects.nonNull(objectFromStore
                                .getJsonObject("data")) && Objects.nonNull(objectFromStore
                                .getJsonObject("data").getJsonObject("documentDetails")
                                .getString("contentIndexStatus")) && Objects.nonNull(objectFromStore
                                .getJsonObject("data").getJsonObject("documentDetails")
                                        .getString("document"))) {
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

                        boolean isFailedStatus = "FAILED".equals(status);
                        boolean isCompletedStatus = "COMPLETED".equals(status);
                        boolean isInProgressStatus = "IN_PROGRESS".equals(status);
                        boolean isSameS3ObjectReference = Objects.equals(s3ObjectReferenceInRequest,
                                s3ObjectReferenceAlreadySaved);

                        // Check for not-null condition
                        boolean isS3ObjectReferenceNotNull = s3ObjectReferenceInRequest != null
                                && s3ObjectReferenceAlreadySaved != null;


                        contextLogger.debug("upsertModeledObjectInternal status {} "
                                        + " s3ObjectReferenceAlreadySaved {},  s3ObjectReferenceInRequest {}", status,
                                s3ObjectReferenceAlreadySaved, s3ObjectReferenceInRequest);

                        contextLogger.debug("upsertModeledObjectInternal isS3ObjectReferenceNotNull {} "
                                + " isSameS3ObjectReference {},  isCompletedStatus {}", isS3ObjectReferenceNotNull,
                                isSameS3ObjectReference, isCompletedStatus);
                        //Point 4 existing object for update and none for create
                        if (Objects.isNull(objectFromStore)
                                || (isS3ObjectReferenceNotNull && isSameS3ObjectReference && isFailedStatus)
                                || (isS3ObjectReferenceNotNull && !isSameS3ObjectReference && (isFailedStatus
                                || isCompletedStatus))
                                || isInProgressStatus) {
                            //Point 5 update status to IN_PROGRESS
                            jsonObject.getJsonObject("data").getJsonObject("documentDetails")
                                    .put("contentIndexStatus", "IN_PROGRESS");
                            //Point 5 save into s3
                            return putModeledObjectForTLS3(s3TypeEnum, keyRelative, jsonObject, s3Options,
                                    objectFromStore, isUpdate)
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
                                                    return indexIntoOpensearch(elasticsearchClientRx, esIndexTypeEnum,
                                                            jsonObject, res)
                                                            .doOnSuccess(success ->
                                                                    contextLogger.debug("Request successfully "
                                                                            + "executed for document type. "))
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
                                        return indexIntoOpensearch(elasticsearchClientRx, esIndexTypeEnum, jsonObject,
                                                res)
                                                .doOnSuccess(success ->
                                                        contextLogger.debug("Request successfully "
                                                                + "executed."))
                                                .doOnError(err -> contextLogger.error("Error "
                                                        + "while executing request", err));

                                    }).doOnError(err -> contextLogger.error("Error while inserting data"
                                                    + " into s3 for tls3upsert", err));
                        }
                    } else {
                        return putModeledObjectForTLS3(s3TypeEnum, keyRelative, jsonObject, s3Options, objectFromStore,
                                isUpdate)
                                .flatMap(res -> {
                                    schemaId.set(jsonObject.getString("schemaId"));
                                    jsonObject.put(schemaId.get(), jsonObject.getValue("data"));
                                    jsonObject.remove("data");
                                    contextLogger.debug("Upsert request paylaod for opensearch: {}",
                                            jsonObject.toString());
                                    return indexIntoOpensearch(elasticsearchClientRx, esIndexTypeEnum, jsonObject, res)
                                            .doOnSuccess(success ->
                                                    contextLogger.debug("Request successfully "
                                                            + "executed"))
                                            .doOnError(err -> contextLogger.error("Error "
                                                    + "while executing request ", err));
                                }).doOnError(err -> contextLogger.error("Error while inserting data into"
                                                + " s3 for tls3upsert", err));
                    }
                }).doOnError(err -> contextLogger.error("Error while inserting data into s3 for "
                                + "tls3upsert", err));
    }

    /**
     * Retrieves a document from S3
     *
     * @param s3TypeEnum          The S3 type.
     * @param s3DocumentKeyRelative The S3 document key.
     * @return Maybe containing the document content.
     */
    Maybe<String> getSearchTermsFromS3(S3TypeEnum s3TypeEnum, String s3DocumentKeyRelative) {
        return dnpContextRx.worldview().s3()
                .getUnmodeledObjectAsBase64Encoded(s3TypeEnum, s3DocumentKeyRelative)
                .doOnSuccess(doc -> contextLogger.debug("Fetched document from S3: " + s3DocumentKeyRelative))
                .doOnError(err -> contextLogger.error("Unable to fetch document from S3 for search terms "
                                + "with key: {}", s3DocumentKeyRelative, err));
    }

    private Single<PutObjectResponse> indexIntoOpensearch(ElasticsearchClientRx elasticsearchClientRx,
                                                          ESIndexTypeEnum esIndexTypeEnum,
                                                          JsonObject jsonObject,
                                                          PutObjectResponse res) {
        ElasticsearchClientRxImpl elasticsearchClientRxImpl =
                getElasticsearchClientRxImplInstance(elasticsearchClientRx);
        return elasticsearchClientRxImpl.indexInternal(esIndexTypeEnum, List.of(jsonObject.toString()),
                        DocWriteRequest.OpType.INDEX, ESApiVersionEnum.V1, true)
                .flatMap(indexResponse -> Single.just(res));
    }

    ElasticsearchClientRxImpl getElasticsearchClientRxImplInstance(ElasticsearchClientRx elasticsearchClientRx) {
        ElasticsearchClientRxImpl elasticsearchClientRxImpl;
        if (elasticsearchClientRx instanceof ElasticsearchClientRx) {
            elasticsearchClientRxImpl = (ElasticsearchClientRxImpl) elasticsearchClientRx;
        } else {
            elasticsearchClientRxImpl = null;
            throw new IllegalStateException("The Elasticsearch Client Impl needs to be passed in "
                    + "order to index the data into opensearch");
        }
        return elasticsearchClientRxImpl;
    }

    private Completable sendRequestToDeciderHandler(S3TypeEnum s3TypeEnum, String s3DocKeyRelative,
                                                    String s3ObjectKeyRelative, String s3ETag) {

        return Single.fromCallable(() -> objectMapper.readValue(s3ETag, String.class))
                .map(s3ETagActual -> {
                    // Build Data
                    com.tracelink.dnp.pojos.opensearchmanager.documentobjecttypedefinitionv1.Data data =
                            new com.tracelink.dnp.pojos.opensearchmanager.documentobjecttypedefinitionv1.Data();
                    data.setS3BucketType(s3TypeEnum.toString());
                    data.setS3DocumentKeyRelative(s3DocKeyRelative);
                    data.setS3ModeledObjectETag(s3ETag);
                    data.setS3ModeledObjectKeyRelative(s3ObjectKeyRelative);

                    // Build Top-level Object
                    OpensearchManagerDocumentObjectTypeDefinitionV1 message =
                            new OpensearchManagerDocumentObjectTypeDefinitionV1();
                    message.setId(Guid.type1());
                    message.setData(data);
                    return message;
                })
                .flatMapCompletable(message -> {
                    String appName = moduleContext.getApplicationName();
                    String serviceName = appName + ":" + appName + "-document-object-service";
                    return dnpContextRx.transport().messages()
                            .sendRequest("opensearch-manager:document-object-message-type:v1",
                                    serviceName, message, new MessageOptions().withPartitionGroupConfiguration(
                                            new PartitionGroupConfiguration().withPartitionKey(s3ObjectKeyRelative)));
                })
                .doOnComplete(() -> contextLogger.debug("document object message successfully published."))
                .doOnError(throwable ->
                        contextLogger.error("Error while publishing the document object message.", throwable));
    }

    /**
     * Get versionId of S3
     * @param s3TypeEnum s3TypeEnum
     * @param s3Options s3Options
     * @return version id
     */
    private String getVersionId(S3TypeEnum s3TypeEnum, S3Options s3Options) {
        return isVersioningSupported(s3TypeEnum) && Objects.nonNull(s3Options)
                && s3Options.getVersionId() != null
                ? s3Options.getVersionId()
                : null;
    }

    /**
     * Creates a JSON string for a file attachment after verifying the file exists in S3.
     * Sets the file size using S3 metadata. If MIME type is not provided, the content type from S3 is used.
     *
     * @param fileName        Name of the file.
     * @param fileExtension   File extension (e.g., "txt", "pdf").
     * @param mimeType        Optional MIME type. Uses S3 content type if null or empty.
     * @param s3FileReference Path to the file in S3.
     * @return the JSON string of the file attachment.
     */
    @Override
    public String createFileAttachmentJson(String fileName, String fileExtension, String mimeType,
                                           String s3FileReference) {
        return s3ClientRxImplHelper.buildFileAttachmentJson(fileName, fileExtension, mimeType,
                        s3FileReference, S3TypeEnum.STATIC)
                .blockingGet();
    }

}
