package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToGetRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToPutRequest;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.schema.Schema;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.util.json.JsonAttributes;
import com.tracelink.wvcache.rx.datacache.LoadedData;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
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

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.commons.lang3.StringUtils.isEmpty;

@SuppressWarnings({"unused", "WeakerAccess"})
public class S3ClientRxImpl extends BaseS3Client implements S3ClientRx {

    private static final String PRESIGN_URL_POLICYNAME = "worldview.presignedURLpolicy";
    private final PolicyClientRx policyClientRx;
    private final SolutionClient solutionClient;
    private final EventClientRx eventClientRx;
    private final S3ClientRxCacheAdapter cacheAdapter;

    /**
     * Package-private Constructor. Use S3ClientRxBuilder with build() method
     *
     * @param vertx                   Vertx instance
     * @param headers                 event headers
     * @param clientConfig            {@link AwsClientConfiguration}
     * @param s3Client                Aws S3 client
     * @param s3AsyncClient           Aws S3 async client
     * @param worldviewMetricRegistry S3 Metric Registry
     * @param schemaValidator         SchemaValidator instance to validate modeled objects against the provided schema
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
            SchemaValidator schemaValidator,
            PolicyClientRx policyClientRx,
            SolutionClient solutionClient,
            RedisClient redisClient,
            EventClientRx eventClientRx,
            MessageClientRx messageClientRx,
            WvFactGenerationConfig wvFactGenerationConfig,
            WvAccessControls wvAccessControls,
            ContextLogger contextLogger,
            ModuleContext moduleContext,
            S3ClientRxCacheAdapter cacheAdapter) {
        super(vertx, headers, s3Client, s3AsyncClient, clientConfig, contextLogger, schemaValidator,
                worldviewMetricRegistry, messageClientRx, redisClient, wvFactGenerationConfig, wvAccessControls,
                moduleContext);
        this.policyClientRx = policyClientRx;
        this.solutionClient = solutionClient;
        this.eventClientRx = eventClientRx;
        this.cacheAdapter = cacheAdapter;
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
                builder.getSchemaValidator(),
                builder.getPolicyClientRx(),
                builder.getSolutionClient(),
                builder.getRedisClient(),
                builder.getEventClientRx(),
                builder.getMessageClientRx(),
                builder.getWvFactGenerationConfig(),
                builder.getWvAccessControls(),
                builder.getContextLogger(),
                builder.getModuleContext(),
                builder.getCacheAdapter());
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<Boolean> doesObjectExist(S3TypeEnum s3TypeEnum, String keyRelative, S3Options s3Options) {
        contextLogger.debug("Invoked doesObjectExist on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        String versionId = isVersioningSupported(s3TypeEnum) && Objects.nonNull(s3Options)
                ? s3Options.getVersionId()
                : null;

        Single<Boolean> action = doesObjectExistInternal(s3TypeEnum, keyRelative, versionId)
                .onErrorResumeNext(ex -> {
                    contextLogger.info("Unknown error = " + ex.getMessage(), ex);
                    return Single.just(false);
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

        String versionId = isVersioningSupported(s3TypeEnum) && Objects.nonNull(s3Options)
                ? s3Options.getVersionId()
                : null;

        Maybe<HeadObjectResponse> action = headObjectInternal(s3TypeEnum, keyRelative, versionId)
                .map(headObjectResponse -> {
                    // remove the "schema-" prefix from the metadata keys and convert them to camel case
                    HeadObjectResponse.Builder builder = headObjectResponse.toBuilder();
                    Map<String, String> metadataFromS3 = headObjectResponse.metadata();
                    Map<String, String> metadata = removeSchemaPrefixFromMetadata(metadataFromS3);
                    metadata = convertMetadataKeysToCamelCase(metadata);
                    return builder.metadata(metadata).build();
                })
                .onErrorResumeNext(ex -> {
                    contextLogger.debug(String.format("Error when calling headObject for key relative %s",
                            keyRelative), ex);
                    if (ex instanceof NoSuchKeyException
                            || ex.getMessage().contains("NoSuchKeyException")
                            || ex.getMessage().contains("The specified version does not exist")
                            || ex.getMessage().contains("Invalid version id specified")
                            || ex.getMessage().contains("null")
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

        int maxKeysToList = 1000; // default value
        if (s3Options != null) {
            int maxKeysToListFromS3Options = s3Options.getMaxKeysToList();
            if (maxKeysToListFromS3Options > 0 && maxKeysToListFromS3Options < 1000) {
                maxKeysToList = maxKeysToListFromS3Options;
            } else {
                return Maybe.error(new BadRequestException("Invalid maxKeysToList passed in S3Options. Please provide "
                        + "a value between 1 and 1000"));
            }
        }

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            keyRelative = "";
        }

        int finalMaxKeysToList = maxKeysToList;

        Maybe<ListObjectsV2Response> action = listObjectsInternal(
                s3TypeEnum,
                keyRelative,
                finalMaxKeysToList,
                null).toMaybe();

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

        int maxKeysToList = 1000; // default value
        if (s3Options != null) {
            int maxKeysToListFromS3Options = s3Options.getMaxKeysToList();
            if (maxKeysToListFromS3Options > 0 && maxKeysToListFromS3Options < 1000) {
                maxKeysToList = maxKeysToListFromS3Options;
            }
        }

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            keyRelative = "";
        }

        int finalMaxKeysToList = maxKeysToList;
        Maybe<ListObjectsV2Response> action = listObjectsInternal(
                s3TypeEnum,
                keyRelative,
                finalMaxKeysToList,
                continuationToken).toMaybe();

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
        if (!S3_ENUM_TYPES_WITH_VERSIONING.contains(s3TypeEnum)) {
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
            int maxKeys = s3Options.getMaxKeysToList();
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
                    contextLogger
            );
        } else {
            action = getModeledObject(getCacheKey(s3TypeEnum, keyRelative, versionId));
        }
        return wrapInMetricsMaybe(action, S3MetricsEnum.GET_MODELED_OBJECT);
    }

    private Maybe<JsonObject> getModeledObject(String fullKeyWithVersion, boolean stripOffNonSchemaMetadata) {
        var s3PathComponents = getS3ObjectPathComponents(fullKeyWithVersion);
        var s3TypeEnum = s3PathComponents.getLeft();
        var keyRelative = s3PathComponents.getMiddle();
        var versionId = LATEST_VERSION_GUID.equals(s3PathComponents.getRight()) ? null : s3PathComponents.getRight();

        return getObjectMetadata(s3TypeEnum, keyRelative, versionId)
                .filter(metadata -> hasAccess(keyRelative, metadata))
                .switchIfEmpty(Maybe.empty())
                .flatMap(metadata -> getModeledObjectInternal(
                        s3TypeEnum, keyRelative, versionId, stripOffNonSchemaMetadata).toMaybe())
                .onErrorResumeNext(ex -> {
                    return handleExceptionMaybe(ex, s3TypeEnum, keyRelative);
                });
    }

    private Maybe<JsonObject> getModeledObject(String fullKeyWithVersion) {
        return getModeledObject(fullKeyWithVersion, true);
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

        String versionId = isVersioningSupported(s3TypeEnum) && Objects.nonNull(s3Options)
                ? s3Options.getVersionId()
                : null;
        Maybe<byte[]> action = getObjectInternal(s3TypeEnum, keyRelative, versionId).toMaybe()
                .flatMap(getObjectResponse -> {
                    // access control
                    Map<String, String> metadata =
                            convertMetadataKeysToCamelCase(getObjectResponse.response().metadata());
                    // return empty if user does not have access
                    if (!hasAccess(keyRelative, metadata)) {
                        return Maybe.empty();
                    }
                    return Maybe.just(getObjectResponse.asByteArray());
                })
                .onErrorResumeNext(ex -> {
                    return handleExceptionMaybe(ex, s3TypeEnum, keyRelative);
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

        String versionId = isVersioningSupported(s3TypeEnum) && Objects.nonNull(s3Options)
                ? s3Options.getVersionId()
                : null;
        Maybe<Map<String, String>> action =
                getObjectMetadata(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), versionId)
                        .toMaybe()
                        .flatMap(metadataFromS3 -> {
                            // access control
                            Map<String, String> metadataWithPrefix = convertMetadataKeysToCamelCase(metadataFromS3);
                            Map<String, String> metadata = removeSchemaPrefixFromMetadata(metadataWithPrefix);

                            // return empty if user does not have access
                            if (!hasAccess(keyRelative, metadata)) {
                                return Maybe.empty();
                            }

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

        String versionId = isVersioningSupported(s3TypeEnum) && Objects.nonNull(s3Options)
                ? s3Options.getVersionId()
                : null;
        Maybe<Map<String, String>> action = getTagsInternal(s3TypeEnum, keyRelative, versionId)
                .map(getObjectTaggingResponse ->
                        getObjectTaggingResponse.tagSet().stream().collect(Collectors.toMap(Tag::key, Tag::value)))
                .onErrorResumeNext(ex -> {
                    return handleExceptionMaybe(ex, s3TypeEnum, keyRelative);
                });

        return wrapInMetricsMaybe(action, S3MetricsEnum.GET_TAGS);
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

        // check if object already exists
        Single<PutObjectResponse> action = doesObjectExistInternal(s3TypeEnum, keyRelative)
                .flatMap(exists -> {
                    if (exists) {
                        throw keyAlreadyExistsException(keyRelative);
                    }
                    return putModeledObjectInternal(s3TypeEnum, keyRelative, jsonObject, false, null);
                })
                .onErrorResumeNext(e -> {
                    contextLogger.error("Error in putModeledObject: {}", e.getMessage(), e);
                    return Single.error(e);
                });

        return wrapInMetricsSingle(action, S3MetricsEnum.PUT_MODELED_OBJECT, getCacheKey(s3TypeEnum,
                keyRelative, LATEST_VERSION_GUID));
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
                doesObjectExistInternal(s3TypeEnum, keyRelative)
                        .flatMap(objectExists -> {
                            if (objectExists) {
                                return Single.error(keyAlreadyExistsException(keyRelative));
                            }

                            // prepare metadata to store in s3
                            Map<String, String> metadata = new HashMap<>();
                            if (s3Options != null && s3Options.getMetadataForUnmodeledObject() != null) {
                                metadata = s3Options.getMetadataForUnmodeledObject();
                            }
                            // put ownerId
                            metadata.put(OWNER_ID, ownerId);

                            return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                    "application/octet-stream",
                                    convertMetadataKeysToSnakeCase(metadata), false);
                        });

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
        Single<PutObjectResponse> action = getObjectMetadata(s3TypeEnum, keyRelative)
                .map(metadata -> {
                    boolean hasAccess = hasAccess(keyRelative, metadata);
                    if (!hasAccess) {
                        throw accessDeniedException();
                    }
                    String schemaId = getSchemaIdFromJsonObject(jsonObject);
                    int schemaVersion = getSchemaVersionFromJsonObject(jsonObject);
                    isValidSchemaIdAndVersionForUpdate(schemaId, schemaVersion, metadata);
                    return metadata;
                })
                .flatMap(metadata -> getModeledObjectInternal(s3TypeEnum, keyRelative))
                .flatMap(objectFromStore -> {
                    return putModeledObjectInternal(s3TypeEnum, keyRelative, jsonObject, true, objectFromStore);
                })
                .onErrorResumeNext(e -> {
                    if (e instanceof NoSuchKeyException || e.getMessage().contains("NoSuchKeyException")) {
                        return Single.error(keyRelativeNotFoundException(keyRelative));
                    }
                    contextLogger.error("Error in putModeledObject: {}", e.getMessage(), e);
                    return Single.error(e);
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

        // check if object exists
        Single<PutObjectResponse> action =
                getObjectMetadata(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative))
                        .flatMap(metadataFromS3 -> {
                            if (metadataFromS3 == null) {
                                throw keyRelativeNotFoundException(keyRelative);
                            }

                            // access control
                            metadataFromS3 = convertMetadataKeysToCamelCase(metadataFromS3);
                            // throw exception if user does not have access
                            if (!hasAccess(keyRelative, metadataFromS3)) {
                                throw accessDeniedException();
                            }

                            // create metadata and add ownerId
                            Map<String, String> metadata = new HashMap<>();
                            if (s3Options != null && s3Options.getMetadataForUnmodeledObject() != null) {
                                metadata = s3Options.getMetadataForUnmodeledObject();
                            }
                            metadata.put(OWNER_ID, ownerId);

                            // prepare metadata to store in s3
                            Map<String, String> metadataToS3 = convertMetadataKeysToSnakeCase(metadata);

                            return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                    "application/octet-stream", metadataToS3, true);
                        });

        return wrapInMetricsSingle(action, S3MetricsEnum.UPDATE_UNMODELED_OBJECT_AS_BYTES);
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

        // cannot delete an object in a versioned bucket
        if (isVersioningSupported(s3TypeEnum)) {
            return Single.error(new BadRequestException("Use deleteObjectV2 to delete objects in a versioned bucket"));
        }

        // check if object exists
        Single<Boolean> action = getObjectMetadata(s3TypeEnum, keyRelative)
                .flatMap(metadata -> {
                    if (Objects.isNull(metadata)) {
                        return Single.error(keyRelativeNotFoundException(keyRelative));
                    }
                    if (!hasAccess(keyRelative, metadata)) {
                        contextLogger.debug("The user does not have access to delete key: {}", keyRelative);
                        return Single.error(accessDeniedException());
                    }
                    return deleteObjectInternal(s3TypeEnum, keyRelative, metadata);
                });

        return wrapInMetricsSingle(action, S3MetricsEnum.DELETE_OBJECT);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<List<String>> deleteObjects(S3TypeEnum s3TypeEnum, List<String> keyRelatives) {
        contextLogger.debug("Invoked deleteObjects on S3ClientRx, s3TypeEnum:{}, keyRelatives:{}",
                s3TypeEnum, keyRelatives);

        // cannot delete objects in a versioned bucket
        if (isVersioningSupported(s3TypeEnum)) {
            return Single.error(new BadRequestException("Use deleteObjectsV2 to delete objects in a versioned bucket"));
        }

        Single<List<String>> action = getObjectsMetadata(s3TypeEnum, keyRelatives)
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
                        .toList());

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

        String versionId = isVersioningSupported(s3TypeEnum) && Objects.nonNull(s3Options)
                ? s3Options.getVersionId()
                : null;

        // if versionId is a deleteMarker, get the latest object version
        Single<Map<String, String>> getObjectMetadataMaybe = StringUtils.isNotEmpty(versionId)
                ? isADeleteMarker(s3TypeEnum, keyRelative, versionId)
                .flatMap(deleteMarker -> {
                    if (deleteMarker) {
                        return getLatestVersion(s3TypeEnum, keyRelative)
                                .flatMap(latestVersion -> getObjectMetadata(s3TypeEnum, keyRelative, latestVersion));
                    } else {
                        return getObjectMetadata(s3TypeEnum, keyRelative, versionId);
                    }
                })
                : getObjectMetadata(s3TypeEnum, keyRelative);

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

        return wrapInMetricsSingle(action, S3MetricsEnum.DELETE_OBJECT);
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
        Single<List<Pair<DeletedObject, S3Error>>> deletedObjectsPair = getVersionedObjectsMetadata(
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
                                                .key(keyRelative.get())
                                                .versionId(versionId.get())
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
                        .toList());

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

        return wrapInMetricsSingle(action, S3MetricsEnum.DELETE_OBJECTS);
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
            action = presignedUrlToPutInternal((S3PresignedToPutRequest) request);
        } else {
            action = Single.error(new BadRequestException("Invalid S3PresignedRequest"));
        }

        return wrapInMetricsSingle(action, S3MetricsEnum.GENERATE_PRESIGNED_URL);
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

        String sourceVersionId = isVersioningSupported(sourceS3Type) && Objects.nonNull(s3Options)
                ? s3Options.getVersionId()
                : null;

        Single<PutObjectResponse> action = doesObjectExistInternal(sourceS3Type, sourceKeyRelative, sourceVersionId)
                .filter(exists -> exists)
                .switchIfEmpty(Single.error(keyRelativeNotFoundException(sourceKeyRelative)))
                .flatMap(exists -> hasAccess(sourceS3Type, sourceKeyRelative, sourceVersionId))
                .filter(access -> access)
                .switchIfEmpty(Single.error(
                        accessDeniedException("User does not have access to copy the source object")))
                .flatMap(access -> copyObjectInternal(sourceS3Type, sourceKeyRelative, sourceVersionId,
                        destinationS3Type, destinationKeyRelative))
                .onErrorResumeNext(ex -> handleExceptionSingle(ex, sourceS3Type, sourceKeyRelative, sourceVersionId));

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

        Single<PutObjectResponse> action = copyPresignedUrlObjectInternal(sourcePresignedUrl,
                destinationS3Type, destinationKeyRelative);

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

        Single<byte[]> action =
                Single.fromCallable(() -> HttpRequest.newBuilder().uri(new URI(presignedUrl)).GET().build())
                        .flatMap(request -> {
                            CompletableFuture<HttpResponse<InputStream>> response = HttpClient.newBuilder()
                                    .build()
                                    .sendAsync(request, HttpResponse.BodyHandlers.ofInputStream());
                            return ScheduledRxUtils.singleFromFuture(response);
                        })
                        .map(HttpResponse::body)
                        .map(IOUtils::toByteArray);

        return wrapInMetricsSingle(action, S3MetricsEnum.GET_PRE_SIGNED_OBJECT_AS_BYTES);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<CreateMultipartUploadResponse> createMultipartUpload(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.debug("Invoked createMultipartUpload on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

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
    private Single<JsonObject> getModeledObjectInternal(
            S3TypeEnum s3TypeEnum, String keyRelative, String versionId, boolean stripOffNonSchemaMetadata) {
        return getObjectInternal(s3TypeEnum, keyRelative, versionId)
                .map(getObjectResponse -> {
                    // access control
                    Map<String, String> metadata = getObjectResponse.response().metadata();
                    // construct and return the json object (with metadata and data)
                    JsonObject jsonObject = constructJsonObjectInternal(convertMetadataKeysToCamelCase(metadata),
                            getObjectResponse.asUtf8String(), stripOffNonSchemaMetadata);
                    return jsonObject;
                });
    }

    private Single<JsonObject> getModeledObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative, String versionId) {
        return getModeledObjectInternal(s3TypeEnum, keyRelative, versionId, true);
    }

    private Single<JsonObject> getModeledObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        return getModeledObjectInternal(s3TypeEnum, keyRelative, null, true);
    }

    private Single<JsonObject> getModeledObjectInternal(
            S3TypeEnum s3TypeEnum, String keyRelative, boolean stripOffNonSchemaMetadata) {
        return getModeledObjectInternal(s3TypeEnum, keyRelative, null, stripOffNonSchemaMetadata);
    }

    /**
     * Internal method to put modeled object
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @param jsonObject  jsonObject
     * @param update      update
     * @return PutObjectResponse
     */
    private Single<PutObjectResponse> putModeledObjectInternal(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            JsonObject jsonObject,
            boolean update,
            JsonObject objectFromStore) throws WvClientException, BadRequestException {

        String fullKey = generateKey(s3TypeEnum, keyRelative);
        String schemaId = getSchemaIdFromJsonObject(jsonObject);
        int schemaVersion = getSchemaVersionFromJsonObject(jsonObject);
        AtomicBoolean processNetworkIdExistsInSchema = new AtomicBoolean(false);
        AtomicReference<String> solutionId = new AtomicReference<>(null);
        AtomicReference<TLCustomizationCache.Customization> customization =
                new AtomicReference<>(null);

        // fetch schemas, models and business rules from MDM
        Single<PutObjectResponse> putObjectResponseSingle = getLatestCustomizationFromRedis(getSolutionId(), schemaId)
                .map(customizationFromRedis -> {
                    customization.set(customizationFromRedis);
                    return customization;
                })
                .onErrorResumeNext(throwable -> {
                    contextLogger.error("Failed to retrieve customizations from Redis", throwable);
                    return Single.just(customization);
                })
                .map(c -> {
                    // check if schema has the processNetworkId
                    Schema schema = schemaValidator.getSchema(schemaId, schemaVersion);
                    contextLogger.debug("s3AccessControl: schemaId: {}, schemaVersion: {}", schemaId, schemaVersion);
                    if (Objects.nonNull(schema) && Objects.nonNull(schema.getDataNode())
                            && schema.getDataNode().get(PROPERTIES_NODE) != null
                            && schema.getDataNode().get(PROPERTIES_NODE).get(PROCESS_NETWORK_ID) != null) {
                        contextLogger.info("ProcessNetworkId is found in schema");
                        processNetworkIdExistsInSchema.set(true);
                    }
                    return validateJsonObject(jsonObject).get();
                }).map(isValid -> extractMetadataFromJsonObject(jsonObject))
                .map(metadata -> {
                    jsonObject.forEach(entry -> {
                        String key = entry.getKey();
                        if (key.equals(JsonAttributes.DATA)) {
                            String dataStr = entry.getValue().toString();
                            if (!(StringUtils.isEmpty(dataStr) && StringUtils.isBlank(dataStr))) {
                                // put partnerNodeId in metadata
                                String partnerNodeId = JsonObject.fromJson(dataStr).get()
                                        .getString(PARTNER_NETWORK_NODE_ID);
                                metadata.put(PARTNER_NETWORK_NODE_ID, partnerNodeId);
                            }
                        } else {
                            metadata.put("schema-" + key, entry.getValue().toString());
                        }
                    });
                    // put ownerId
                    metadata.put(OWNER_ID, ownerId);
                    // put contextualOwnerId
                    if (StringUtils.isNotEmpty(contextualOwner)) {
                        metadata.put(CONTEXTUAL_OWNER_ID, contextualOwner);
                    }
                    // put processNetworkId in metadata and also overwrite it in jsonObject
                    if (processNetworkIdExistsInSchema.get() && processNetworkId != null) {
                        metadata.put(PROCESS_NETWORK_ID, processNetworkId);
                        JsonObject dataNodeWithProcessNetworkId = jsonObject.getJsonObject(JsonAttributes.DATA);
                        dataNodeWithProcessNetworkId.put(PROCESS_NETWORK_ID, processNetworkId);
                        jsonObject.put(JsonAttributes.DATA, dataNodeWithProcessNetworkId);
                    }

                    if (!hasAccess(keyRelative, metadata)) {
                        throw accessDeniedException();
                    }
                    return convertMetadataKeysToSnakeCase(metadata);
                })
                // get byte array of the object to store on S3
                .flatMap(metadataToS3 -> {
                    byte[] bytes = jsonObject.getJsonObject(JsonAttributes.DATA) != null
                            ? jsonObject.getJsonObject(JsonAttributes.DATA).toBytes().get()
                            : new JsonObject().toBytes().get();
                    boolean isDeltaCalculationNeeded = isDeltaCalculationNeeded(customization.get());
                    FactGenerator.Action action = FactGenerator.Action.CREATE;
                    // if an update operation check for PARTNER_NODE_ID & PROCESS_NETWORK_ID immutability
                    if (update) {
                        action = FactGenerator.Action.UPDATE;
                        // throw an exception if the request has a different PARTNER_NODE_ID
                        String partnerNodeIdInRequest = jsonObject.getJsonObject("data")
                                .getString(PARTNER_NETWORK_NODE_ID);
                        String partnerNodeIdInObject = objectFromStore
                                .getString(PARTNER_NETWORK_NODE_ID);
                        if (StringUtils.isNotEmpty(partnerNodeIdInRequest)
                                && StringUtils.isNotEmpty(partnerNodeIdInObject)
                                && !partnerNodeIdInRequest.equals(partnerNodeIdInObject)) {
                            return Single.error(new BadRequestException(PARTNER_NETWORK_NODE_ID
                                    + " is immutable field and the value of this field has been set"
                                    + " and cannot be updated"));
                        }
                        // throw an exception if the request has a different PROCESS_NETWORK_ID
                        String processNetworkIdInRequest = jsonObject
                                .getString(PROCESS_NETWORK_ID);
                        String processNetworkIdInObject = objectFromStore
                                .getString(PROCESS_NETWORK_ID);
                        if (StringUtils.isNotEmpty(processNetworkIdInRequest)
                                && StringUtils.isNotEmpty(processNetworkIdInObject)
                                && !processNetworkIdInRequest.equals(processNetworkIdInObject)) {
                            return Single.error(new BadRequestException(PROCESS_NETWORK_ID
                                    + " is immutable field and the value of this field has been set"
                                    + " and cannot be updated"));
                        }
                    }
                    // check if delta calculation is needed
                    if (isDeltaCalculationNeeded) {
                        // process the pipeline request -> perform business rule validation and fact generation
                        return processPipelineRequest(fullKey, jsonObject, objectFromStore, action,
                                customization.get())
                                .flatMap(contextPack -> {
                                    var factMessage = contextPack.getPipelineRequestContextList().stream().findFirst()
                                            .map(PipelineRequestContext::getDataMeshFactMessage).orElse(null);
                                    if (isFactGenerationDisabled() || factMessage == null) {
                                        contextLogger.info("Fact generation is disabled or fact message is null");
                                        return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                                "application/octet-stream", metadataToS3, update);
                                    } else {
                                        return publishFactMessageRx(factMessage).onErrorResumeNext(e -> {
                                            contextLogger.error("Failed to publish fact message"
                                                    + ", error = " + e.getMessage(), e);
                                            if (skipFailingTxInCaseOfErrorsWhileFactGeneration()) {
                                                return Completable.fromSingle(putObjectInternal(
                                                        s3TypeEnum, keyRelative, bytes,
                                                        "application/octet-stream", metadataToS3, update));
                                            } else {
                                                return Completable.fromSingle(Single.error(
                                                        new BadRequestException("Failed to publish fact message"
                                                                + " and hence failing the transaction", e)));
                                            }
                                        })
                                                .andThen(putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                                        "application/octet-stream", metadataToS3, update));
                                    }
                                });
                    } else {
                        return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                "application/octet-stream", metadataToS3, update);
                    }
                });

        if (cacheAdapter.getGlobalCacheEnabled() && cacheAdapter.getWvCacheConfig().isEnableS3DataCache()) {
            // invalidate the cache key and then perform put
            String cacheKey = getCacheKey(s3TypeEnum, keyRelative, LATEST_VERSION_GUID);
            return cacheAdapter.getMemcachedClient().get(cacheKey)
                    .flatMap(cacheEntry -> cacheAdapter.getCacheInvalidator()
                            .invalidateOne(cacheAdapter.getMemcachedClient(), cacheKey))
                    .flatMap(result -> {
                        if (Objects.nonNull(result.getThrowable())) {
                            return Single.error(result.getThrowable());
                        }
                        return putObjectResponseSingle;
                    })
                    .onErrorResumeNext(throwable -> {
                        if (throwable instanceof NotFoundException) {
                            return putObjectResponseSingle;
                        } else {
                            contextLogger.debug("Failed to invalidate cache key: " + cacheKey);
                            return Single.error(cacheInvalidationException(cacheKey, throwable));
                        }
                    });
        } else {
            return putObjectResponseSingle;
        }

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
            Boolean update) {

        // prepare the request
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                .bucket(bucket)
                .key(fullKey)
                .contentLength((long) bytes.length)
                .contentEncoding(contentEncoding)
                .metadata(metadata);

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
        return ScheduledRxUtils.singleFromFuture(response);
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

        var deleteObjectResponseSingle = getModeledObjectInternal(s3TypeEnum, keyRelative).flatMap(objectFromS3 -> {
            objectFromStore.set(objectFromS3);
            String schemaId = getSchemaIdFromJsonObject(objectFromStore.get());
            // fetch schemas, models and business rules from MDM
            return getLatestCustomizationFromRedis(getSolutionId(), schemaId)
                    .map(customizationFromRedis -> {
                        customization.set(customizationFromRedis);
                        return customization;
                    })
                    .onErrorResumeNext(throwable -> {
                        contextLogger.error("Failed to retrieve customizations from Redis", throwable);
                        return Single.just(customization);
                    })
                    .flatMap(c -> {
                        if (isDeltaCalculationNeeded(customization.get())) {
                            return processPipelineRequest(fullKey, new JsonObject(), objectFromStore.get(),
                                    FactGenerator.Action.DELETE, customization.get())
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
                                            return publishFactMessageRx(factMessage).onErrorResumeNext(e -> {
                                                contextLogger.error("Failed to publish fact message"
                                                        + ", error = " + e.getMessage(), e);
                                                if (skipFailingTxInCaseOfErrorsWhileFactGeneration()) {
                                                    return Completable.fromSingle(
                                                            ScheduledRxUtils.singleFromFuture(
                                                                    s3AsyncClient.deleteObject(request)));
                                                } else {
                                                    return Completable.fromSingle(Single.error(
                                                            new BadRequestException("Failed to publish fact message"
                                                                    + " and hence failing the transaction", e)));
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
            // invalidate the cache key and then perform delete
            String cacheKey = getCacheKey(s3TypeEnum, keyRelative, LATEST_VERSION_GUID);
            return cacheAdapter.getMemcachedClient().get(cacheKey)
                    .flatMap(cacheEntry -> cacheAdapter.getCacheInvalidator()
                            .invalidateOne(cacheAdapter.getMemcachedClient(), cacheKey))
                    .flatMap(result -> {
                        if (Objects.nonNull(result.getThrowable())) {
                            return Single.error(result.getThrowable());
                        }
                        return deleteObjectResponseSingle;
                    })
                    .onErrorResumeNext(throwable -> {
                        if (throwable instanceof NotFoundException) {
                            return deleteObjectResponseSingle;
                        } else {
                            contextLogger.debug("Failed to invalidate cache key: " + cacheKey);
                            return Single.error(cacheInvalidationException(cacheKey, throwable));
                        }
                    });
        } else {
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

        AtomicBoolean deletingADeleteMarker = new AtomicBoolean(false);

        // if versionId is a deleteMarker, get the latest object version
        Single<JsonObject> getModeledObjectMaybe = StringUtils.isNotEmpty(versionId)
                ? isADeleteMarker(s3TypeEnum, keyRelative, versionId)
                .flatMap(deleteMarker -> {
                    if (deleteMarker) {
                        deletingADeleteMarker.set(deleteMarker);
                        return getLatestVersion(s3TypeEnum, keyRelative)
                                .flatMap(latestVersionId ->
                                        getModeledObjectInternal(s3TypeEnum, keyRelative, latestVersionId));
                    } else {
                        return getModeledObjectInternal(s3TypeEnum, keyRelative, versionId);
                    }
                })
                : getModeledObjectInternal(s3TypeEnum, keyRelative);

        contextLogger.info("deletingADeleteMarker: {}", deletingADeleteMarker.get());

        Single<DeleteObjectResponse> deleteObjectResponseSingle = getModeledObjectMaybe.flatMap(objectFromS3 -> {
            objectFromStore.set(objectFromS3);
            String schemaId = getSchemaIdFromJsonObject(objectFromStore.get());
            // fetch schemas, models and business rules from MDM
            return getLatestCustomizationFromRedis(getSolutionId(), schemaId)
                    .map(customizationFromRedis -> {
                        customization.set(customizationFromRedis);
                        return customization;
                    })
                    .onErrorResumeNext(throwable -> {
                        contextLogger.error("Failed to retrieve customizations from Redis", throwable);
                        return Single.just(customization);
                    })
                    .flatMap(c -> {
                        if (isDeltaCalculationNeeded(customization.get())) {
                            return (deletingADeleteMarker.get()
                                    ? processPipelineRequest(fullKey, objectFromStore.get(), new JsonObject(),
                                    FactGenerator.Action.CREATE, customization.get())
                                    : processPipelineRequest(fullKey, new JsonObject(), objectFromStore.get(),
                                    FactGenerator.Action.DELETE, customization.get()))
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
                                            return publishFactMessageRx(factMessage).onErrorResumeNext(e -> {
                                                contextLogger.error("Failed to publish fact message"
                                                        + ", error = " + e.getMessage(), e);
                                                if (skipFailingTxInCaseOfErrorsWhileFactGeneration()) {
                                                    return Completable.fromSingle(
                                                            ScheduledRxUtils.singleFromFuture(
                                                                    s3AsyncClient.deleteObject(builder.build())));
                                                } else {
                                                    return Completable.fromSingle(Single.error(
                                                            new BadRequestException("Failed to publish fact message"
                                                                    + " and hence failing the transaction", e)));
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

            return cacheAdapter.getCacheInvalidator().invalidateMany(cacheAdapter.getMemcachedClient(), cacheKeys)
                    .toList()
                    .flatMap(results -> {
                        for (var result : results) {
                            String cacheKey = result.getEffectiveKey();
                            Throwable throwable = result.getThrowable();
                            if (Objects.nonNull(throwable) && !(throwable instanceof NotFoundException)) {
                                return Single.error(throwable);
                            }
                        }
                        return deleteObjectResponseSingle;
                    })
                    .onErrorResumeNext(throwable -> {
                        if (throwable instanceof NotFoundException) {
                            return deleteObjectResponseSingle;
                        } else {
                            contextLogger.debug("Failed to invalidate one or more cacheKeys: " + cacheKeys);
                            return Single.error(cacheInvalidationException(cacheKeys, throwable));
                        }
                    });
        } else {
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
     * Get solutionId from solutionClientRx
     *
     * @return solutionId
     * @throws WvClientException if solutionClientRx is null
     */
    private String getSolutionId() throws WvClientException {
        if (solutionClient == null) {
            throw new WvClientException("SolutionClient passed to S3ClientRx is null");
        }
        return solutionClient.id();
    }

    private S3ObjectLoader createDataLoader() {
        return new S3ObjectLoader(cacheAdapter.getWvCacheConfig(), !wvAccessControls.isAccessControlsDisabled()) {
            @Override
            public Single<LoadedData> load(Set<String> keys) {
                contextLogger.debug("DataLoader: getting {} records from db", keys.size());
                return Single.fromCallable(() -> keys.iterator().next())
                        .flatMapMaybe(key -> getModeledObject(key, false)
                                .defaultIfEmpty(new JsonObject())
                                .map(s3Object -> {
                                    if (s3Object.isEmpty()) {
                                        return new LoadedData(Collections.emptyMap(), Collections.emptyMap());
                                    } else {
                                        String schemaId = s3Object.getString("schema-" + SCHEMA_ID);
                                        return new LoadedData(Map.of(key, s3Object.toString()), Map.of(key, schemaId));
                                    }
                                }))
                        .toSingle();
            }

            @Override
            public Map<String, Object> getAccessControlFields(Map<String, Object> cachedDoc) {
                String ownerId = cachedDoc.get(OWNER_ID).toString();
                String schemaId = cachedDoc.containsKey(SCHEMA_ID)
                        ? cachedDoc.get(SCHEMA_ID).toString()
                        : cachedDoc.get("schema-" + SCHEMA_ID).toString();
                String schemaVersion = cachedDoc.containsKey(SCHEMA_VERSION)
                        ? cachedDoc.get(SCHEMA_VERSION).toString()
                        : cachedDoc.get("schema-" + SCHEMA_VERSION).toString();

                Map<String, Object> accessControlFields =
                        new HashMap<>(Map.of(OWNER_ID, ownerId, SCHEMA_ID, schemaId, SCHEMA_VERSION, schemaVersion));

                var dataMap = (HashMap<String, String>) (cachedDoc.get("data"));
                if (dataMap.get(PARTNER_NETWORK_NODE_ID) != null) {
                    accessControlFields.put(PARTNER_NETWORK_NODE_ID, dataMap.get(PARTNER_NETWORK_NODE_ID));
                }
                if (dataMap.get(PROCESS_NETWORK_ID) != null) {
                    accessControlFields.put(PROCESS_NETWORK_ID, dataMap.get(PROCESS_NETWORK_ID));
                }

                return accessControlFields;
            }
        };
    }
}
