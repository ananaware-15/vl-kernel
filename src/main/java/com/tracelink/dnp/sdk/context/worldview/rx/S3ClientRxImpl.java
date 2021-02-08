package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToGetRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToPutRequest;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.util.json.JsonAttributes;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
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
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.Tag;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static org.apache.commons.lang3.StringUtils.isEmpty;

@SuppressWarnings({"unused", "WeakerAccess"})
public class S3ClientRxImpl extends BaseS3Client implements S3ClientRx {

    private static final String PRESIGN_URL_POLICYNAME = "worldview.presignedURLpolicy";
    private final PolicyClientRx policyClientRx;

    /**
     * Package-private Constructor. Use S3ClientRxBuilder with build() method
     *
     * @param vertx                    Vertx instance
     * @param headers                  event headers
     * @param clientConfig             {@link AwsClientConfiguration}
     * @param s3Client                 Aws S3 client
     * @param s3AsyncClient            Aws S3 async client
     * @param s3MetricRegistry         S3 Metric Registry
     * @param schemaValidator          SchemaValidator instance to validate modeled objects against the provided schema
     * @param policyClientRx           The policyClient to use when checking authz policies
     * @param messageClientRx          The messageClient to use when publishing fact messages
     * @param isFactGenerationDisabled Flag to indicate if fact generation should be disabled
     * @param wvAccessControls         The access control parameters
     * @param contextLogger            context logger {@link ContextLogger}
     */
    S3ClientRxImpl(
            Vertx vertx,
            DnpHeaderData headers,
            AwsClientConfiguration clientConfig,
            S3Client s3Client,
            S3AsyncClient s3AsyncClient,
            S3MetricRegistry s3MetricRegistry,
            SchemaValidator schemaValidator,
            PolicyClientRx policyClientRx,
            MessageClientRx messageClientRx,
            boolean isFactGenerationDisabled,
            WvAccessControls wvAccessControls,
            ContextLogger contextLogger,
            ModuleContext moduleContext) {
        super(vertx, headers, s3Client, s3AsyncClient, clientConfig, contextLogger, schemaValidator,
                s3MetricRegistry, messageClientRx, isFactGenerationDisabled, wvAccessControls, moduleContext);
        this.policyClientRx = policyClientRx;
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
                builder.getS3MetricRegistry(),
                builder.getSchemaValidator(),
                builder.getPolicyClientRx(),
                builder.getMessageClientRx(),
                builder.isFactGenerationDisabled(),
                builder.getWvAccessControls(),
                builder.getContextLogger(),
                builder.getModuleContext());
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<Boolean> doesObjectExist(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.debug("Invoked doesObjectExist on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        Single<Boolean> action =
                doesObjectExistInternal(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative));
        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.DOES_OBJECT_EXISTS);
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

        return wrapInMetricsMaybe(action, S3MetricRegistry.S3MetricsEnum.LIST_OBJECTS);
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

        return wrapInMetricsMaybe(action, S3MetricRegistry.S3MetricsEnum.LIST_NEXT_BATCH_OF_OBJECTS);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<JsonObject> getModeledObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.debug("Invoked getObject on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Maybe.error(emptyKeyRelativeException());
        }

        Maybe<JsonObject> action = getObjectMetadata(s3TypeEnum, keyRelative)
                .filter(metadata -> hasAccess(keyRelative, metadata))
                .switchIfEmpty(Maybe.empty())
                .flatMap(metadata -> getModeledObjectInternal(s3TypeEnum, keyRelative))
                .onErrorResumeNext(ex -> {
                    contextLogger.debug(String.format("Error when getting ModeledObject for key relative %s",
                            keyRelative), ex);
                    if (ex instanceof NoSuchKeyException || ex.getMessage().contains("NoSuchKeyException")) {
                        return Maybe.empty();
                    }
                    return Maybe.error(ex);
                });

        return wrapInMetricsMaybe(action, S3MetricRegistry.S3MetricsEnum.GET_MODELED_OBJECT);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<byte[]> getUnmodeledObjectAsBytes(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.debug("Invoked getUnmodeledObjectAsBytes on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Maybe.error(emptyKeyRelativeException());
        }

        Maybe<byte[]> action = getObjectInternal(s3TypeEnum, keyRelative).toMaybe()
                .flatMap(getObjectResponse -> {
                    // access control
                    Map<String, String> metadata =
                            convertMetadataKeysToCamelCase(getObjectResponse.response().metadata());
                    // return empty if user does not have access
                    if (!hasAccess(keyRelative, metadata)) {
                        return Maybe.empty();
                    }
                    return Maybe.just(getObjectResponse.asByteArray());
                }).onErrorResumeNext(ex -> {
                    contextLogger.debug(
                            String.format("Error when getting UnmodeledObjectAsBytes for key relative %s",
                                    keyRelative), ex);
                    if (ex instanceof NoSuchKeyException || ex.getMessage().contains("NoSuchKeyException")) {
                        return Maybe.empty();
                    }
                    return Maybe.error(ex);
                });

        return wrapInMetricsMaybe(action, S3MetricRegistry.S3MetricsEnum.GET_UNMODELED_OBJECT_AS_BYTES);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<Map<String, String>> getMetadata(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.debug("Invoked getMetadata on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        Maybe<Map<String, String>> action =
                getObjectMetadata(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative))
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
                            contextLogger.debug(
                                    String.format("Error when getting metadata for key relative %s", keyRelative), ex);
                            if (ex instanceof NoSuchKeyException || ex.getMessage().contains("NoSuchKeyException")) {
                                return Maybe.empty();
                            } else {
                                return Maybe.error(ex);
                            }
                        });

        return wrapInMetricsMaybe(action, S3MetricRegistry.S3MetricsEnum.GET_METADATA);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<Map<String, String>> getTags(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.debug("Invoked getTags on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Maybe.error(emptyKeyRelativeException());
        }

        Maybe<Map<String, String>> action = getTagsInternal(s3TypeEnum, keyRelative)
                .map(getObjectTaggingResponse ->
                        getObjectTaggingResponse.tagSet().stream().collect(Collectors.toMap(Tag::key, Tag::value)))
                .onErrorResumeNext(ex -> {
                    contextLogger.debug(
                            String.format("Error when getting tags for key relative %s", keyRelative), ex);
                    if (ex instanceof NoSuchKeyException || ex.getMessage().contains("NoSuchKeyException")) {
                        return Maybe.empty();
                    } else {
                        return Maybe.error(ex);
                    }
                });

        return wrapInMetricsMaybe(action, S3MetricRegistry.S3MetricsEnum.GET_TAGS);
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
                    return putModeledObjectInternal(s3TypeEnum, keyRelative, jsonObject, false);
                })
                .onErrorResumeNext(e -> {
                    contextLogger.error("Error in putModeledObject: {}", e.getMessage(), e);
                    return Single.error(e);
                });
        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.PUT_MODELED_OBJECT);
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
                doesObjectExistInternal(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative))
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

        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.PUT_UNMODELED_OBJECT_AS_BYTES);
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
                }).flatMap(metadata -> {
                    return putModeledObjectInternal(s3TypeEnum, keyRelative, jsonObject, true);
                })
                .onErrorResumeNext(e -> {
                    if (e instanceof NoSuchKeyException || e.getMessage().contains("NoSuchKeyException")) {
                        return Single.error(keyAlreadyExistsException(keyRelative));
                    }
                    contextLogger.error("Error in putModeledObject: {}", e.getMessage(), e);
                    return Single.error(e);
                });

        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.UPDATE_MODELED_OBJECT);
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

        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.UPDATE_UNMODELED_OBJECT_AS_BYTES);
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

        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.DELETE_OBJECT);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<List<String>> deleteObjects(S3TypeEnum s3TypeEnum, List<String> keyRelatives) {
        contextLogger.debug("Invoked deleteObjects on S3ClientRx, s3TypeEnum:{}, keyRelatives:{}",
                s3TypeEnum, keyRelatives);

        Single<List<String>> action = getObjectsMetadata(s3TypeEnum, keyRelatives)
                .flatMap(listOfPairs -> Observable.fromIterable(listOfPairs)
                        .flatMapSingle(pair -> {
                            String keyRelative = pair.getLeft();
                            Map<String, String> metadata = pair.getRight();
                            if (hasAccess(keyRelative, metadata)) {
                                return deleteObjectInternal(s3TypeEnum, keyRelative, metadata)
                                        .map(isDeleted -> Pair.of(keyRelative, isDeleted));
                            } else {
                                contextLogger.debug("The user does not have access to delete key: {}", keyRelative);
                                return Single.just(Pair.of(keyRelative, false));
                            }
                        })
                        .filter(Pair::getRight)
                        .map(Pair::getLeft)
                        .toList());

        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.DELETE_OBJECTS);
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

        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.GET_PRE_SIGNED_URL);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<String> generatePresignedUrl(S3PresignedRequest request) {
        Single<String> action;

        if (request instanceof S3PresignedToGetRequest) {
            action = hasAccess(request.getS3Type(), request.getKeyRelative())
                    .filter(access -> access)
                    .switchIfEmpty(Single.error(
                            accessDeniedException("User does not have access to the object "
                                    + "to create GET presigned URL")))
                    .flatMap(access -> presignedUrlToGetInternal((S3PresignedToGetRequest) request));
        } else if (request instanceof S3PresignedToPutRequest) {
            action = presignedUrlToPutInternal((S3PresignedToPutRequest) request);
        } else {
            action = Single.error(new BadRequestException("Invalid S3PresignedRequest"));
        }

        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.GENERATE_PRESIGNED_URL);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> copyObject(S3TypeEnum sourceS3Type, String sourceKeyRelative,
                                                S3TypeEnum destinationS3Type, String destinationKeyRelative) {
        contextLogger.debug("Invoked copyObject on S3ClientRx, sourceS3Type:{}, sourceKeyRelative:{}, "
                        + " destinationS3Type:{}, destinationKeyRelative:{} ",
                sourceS3Type, sourceKeyRelative, destinationS3Type, destinationKeyRelative);

        Single<PutObjectResponse> action = hasAccess(sourceS3Type, sourceKeyRelative)
                .filter(access -> access)
                .switchIfEmpty(Single.error(
                        accessDeniedException("User does not have access to copy the source object")))
                .flatMap(access -> copyObjectInternal(sourceS3Type, sourceKeyRelative,
                        destinationS3Type, destinationKeyRelative));

        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.COPY_OBJECT);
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

        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.COPY_PRESIGNED_URL_OBJECT);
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
        Single<byte[]> action = Single.fromCallable(() -> {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(new URI(presignedUrl))
                    .GET()
                    .build();

            CompletableFuture<HttpResponse<InputStream>> response = HttpClient.newBuilder()
                    .build()
                    .sendAsync(request, HttpResponse.BodyHandlers.ofInputStream());

            return IOUtils.toByteArray(response.get().body());
        });

        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.GET_PRE_SIGNED_OBJECT_AS_BYTES);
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

        Single<CreateMultipartUploadResponse> action = ScheduledRxUtils.singleFromFuture(moduleContext, response);

        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.CREATE_MULTIPART_UPLOAD);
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

        Single<CompletedPart> action = ScheduledRxUtils.singleFromFuture(moduleContext, part);

        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.UPLOAD_PART);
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

        Single<CompleteMultipartUploadResponse> action = ScheduledRxUtils.singleFromFuture(moduleContext, response);

        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.COMPLETE_MULTIPART_UPLOAD);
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

        Single<AbortMultipartUploadResponse> action = ScheduledRxUtils.singleFromFuture(moduleContext, response);

        return wrapInMetricsSingle(action, S3MetricRegistry.S3MetricsEnum.ABORT_MULTIPART_UPLOAD);
    }

    /**
     * Inernal method to get modeled object
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return JsonObject
     */
    private Maybe<JsonObject> getModeledObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        return getObjectInternal(s3TypeEnum, keyRelative).toMaybe()
                .flatMap(getObjectResponse -> {
                    // access control
                    Map<String, String> metadata = getObjectResponse.response().metadata();
                    // construct and return the json object (with metadata and data)
                    JsonObject jsonObject = constructJsonObjectInternal(convertMetadataKeysToCamelCase(metadata),
                            getObjectResponse.asUtf8String());
                    return Maybe.just(jsonObject);
                });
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
            boolean update) {
        return validateJsonObject(jsonObject, keyRelative).toSingle()
                // extract metadata
                .map(isValid -> extractMetadataFromJsonObject(jsonObject))
                // prepare metadata to store in S3
                .map(metadata -> {
                    metadata.put(OWNER_ID, ownerId);
                    jsonObject.forEach(entry -> {
                        String key = entry.getKey();
                        if (key.equals(JsonAttributes.DATA)) {
                            String dataStr = entry.getValue().toString();
                            if (!(StringUtils.isEmpty(dataStr) && StringUtils.isBlank(dataStr))) {
                                String partnerNodeId = JsonObject.fromJson(dataStr).get().getString(PARTNER_NODE_ID);
                                metadata.put(PARTNER_NODE_ID, partnerNodeId);
                            }
                        } else {
                            metadata.put("schema-" + key, entry.getValue().toString());
                        }
                    });
                    return metadata;
                })
                .map(this::convertMetadataKeysToSnakeCase)
                .map(metadataToS3 -> {
                    byte[] bytes = jsonObject.getJsonObject(JsonAttributes.DATA) != null
                            ? jsonObject.getJsonObject(JsonAttributes.DATA).toBytes().get()
                            : new JsonObject().toBytes().get();
                    return Triple.of(metadataToS3, bytes, isDeltaCalculationNeeded(jsonObject));
                })
                .flatMap(triple -> {
                    Map<String, String> metadataToS3 = triple.getLeft();
                    byte[] bytes = triple.getMiddle();
                    boolean isDeltaCalculationNeeded = triple.getRight();
                    if (!isDeltaCalculationNeeded) {
                        // if delta calculation is not required
                        return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                "application/octet-stream", metadataToS3, false);
                    } else {
                        // if delta calculation is required
                        if (update) {
                            // if update operation
                            return getModeledObjectInternal(s3TypeEnum, keyRelative).toSingle()
                                    .flatMap(objectFromStore -> processPipelineRequest(jsonObject, objectFromStore,
                                            FactGenerator.Action.UPDATE)
                                            .map(contextPack -> {
                                                if (isFactGenerationDisabled) {
                                                    contextLogger.info("Fact generation is disabled");
                                                    return contextPack;
                                                } else {
                                                    return publishFactMessageRx(contextPack);
                                                }
                                            })
                                            .map(PipelineRequestContextPack::getPipelineRequestContextList)
                                            .flatMap(contexts -> putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                                    "application/octet-stream", metadataToS3, true)));
                        } else {
                            // if put operation
                            return processPipelineRequest(jsonObject, new JsonObject(), FactGenerator.Action.CREATE)
                                    .map(contextPack -> {
                                        if (isFactGenerationDisabled) {
                                            contextLogger.info("Fact generation is disabled");
                                            return contextPack;
                                        } else {
                                            return publishFactMessageRx(contextPack);
                                        }
                                    })
                                    .map(PipelineRequestContextPack::getPipelineRequestContextList)
                                    .flatMap(contexts -> putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                            "application/octet-stream", metadataToS3, false));
                        }
                    }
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
        return ScheduledRxUtils.singleFromFuture(moduleContext, response);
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
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);

        DeleteObjectRequest request = DeleteObjectRequest.builder()
                .bucket(bucket)
                .key(fullKey)
                .build();

        if (metadata.containsKey(JsonAttributes.SCHEMA_ID)) {
            // modeled object
            return getModeledObjectInternal(s3TypeEnum, keyRelative).toSingle()
                    .flatMap(objectFromStore -> {
                        if (isDeltaCalculationNeeded(objectFromStore)) {
                            return processPipelineRequest(new JsonObject(), objectFromStore,
                                    FactGenerator.Action.DELETE)
                                    .map(contextPack -> {
                                        if (isFactGenerationDisabled) {
                                            contextLogger.info("Fact generation is disabled");
                                            return contextPack;
                                        } else {
                                            return publishFactMessageRx(contextPack);
                                        }
                                    })
                                    .map(PipelineRequestContextPack::getPipelineRequestContextList)
                                    .map(contexts -> ScheduledRxUtils.singleFromFuture(moduleContext, s3AsyncClient.deleteObject(request)))
                                    .map(deleteObjectResponse -> {
                                        contextLogger.debug("Successfully deleted object with key: {}", keyRelative);
                                        return true;
                                    })
                                    .onErrorResumeNext(e -> {
                                        contextLogger.debug("Failed to deleted object with key: {}", keyRelative, e);
                                        return Single.just(false);
                                    });
                        } else {
                            return ScheduledRxUtils.singleFromFuture(moduleContext, s3AsyncClient.deleteObject(request))
                                    .map(deleteObjectResponse -> {
                                        contextLogger.debug("Successfully deleted object with key: {}", keyRelative);
                                        return true;
                                    })
                                    .onErrorResumeNext(e -> {
                                        contextLogger.debug("Failed to deleted object with key: {}", keyRelative, e);
                                        return Single.just(false);
                                    });
                        }
                    });
        } else {
            // unmodeled object
            return ScheduledRxUtils.singleFromFuture(moduleContext, s3AsyncClient.deleteObject(request))
                    .map(deleteObjectResponse -> {
                        contextLogger.debug("Successfully deleted object with key: {}", keyRelative);
                        return true;
                    })
                    .onErrorResumeNext(e -> {
                        contextLogger.debug("Failed to deleted object with key: {}", keyRelative, e);
                        return Single.just(false);
                    });
        }
    }

    /**
     * Wrapper to wrap the result of the APIs in their respective metrics
     *
     * @param action action
     * @param metric metric
     * @param <T>    Generic type T
     * @return Maybe T
     */
    private <T> Maybe<T> wrapInMetricsMaybe(Maybe<T> action, S3MetricRegistry.S3MetricsEnum metric) {
        return Maybe.fromCallable(io.micrometer.core.instrument.Timer::start)
                .flatMap(sample ->
                        action.doFinally(() -> {
                            sample.stop(s3MetricRegistry.getTimer(metric).get());
                            s3MetricRegistry.getCounter(metric).get().increment();
                        }));
    }

    /**
     * Wrapper to wrap the result of the APIs in their respective metrics
     *
     * @param action action
     * @param metric metric
     * @param <T>    Generic type T
     * @return Single T
     */
    private <T> Single<T> wrapInMetricsSingle(Single<T> action, S3MetricRegistry.S3MetricsEnum metric) {
        return Single.fromCallable(io.micrometer.core.instrument.Timer::start)
                .flatMap(sample ->
                        action.doFinally(() -> {
                            sample.stop(s3MetricRegistry.getTimer(metric).get());
                            s3MetricRegistry.getCounter(metric).get().increment();
                        }));
    }

}
