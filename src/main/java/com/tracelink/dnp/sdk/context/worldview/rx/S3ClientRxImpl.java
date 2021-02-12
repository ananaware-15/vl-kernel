package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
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
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.Schema;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.util.json.JsonUtils;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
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
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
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
     * @param vertx            Vertx instance
     * @param headers          event headers
     * @param clientConfig     {@link AwsClientConfiguration}
     * @param s3Client         Aws S3 client
     * @param s3AsyncClient    Aws S3 async client
     * @param s3MetricRegistry S3 Metric Registry
     * @param schemaValidator  SchemaValidator instance to validate modeled objects against the provided schema
     * @param policyClientRx   The policyClient to use when checking authz policies
     * @param wvAccessControls The access control parameters
     * @param contextLogger    context logger {@link ContextLogger}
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
            WvAccessControls wvAccessControls,
            ContextLogger contextLogger,
            ModuleContext moduleContext) {
        super(vertx, headers, s3Client, s3AsyncClient, clientConfig, contextLogger, schemaValidator,
                s3MetricRegistry, wvAccessControls, moduleContext);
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

        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        GetObjectRequest request = GetObjectRequest.builder()
                .bucket(bucket)
                .key(fullKey)
                .build();

        CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                s3AsyncClient.getObject(request, AsyncResponseTransformer.toBytes());

        Maybe<JsonObject> action = ScheduledRxUtils.maybeFromFuture(moduleContext, completableFuture)
                .flatMap(getObjectResponse -> {
                    // access control
                    Map<String, String> metadata =
                            convertMetadataKeysToCamelCase(getObjectResponse.response().metadata());
                    // return empty if user does not have access
                    if (!hasAccess(keyRelative, metadata)) {
                        return Maybe.empty();
                    }

                    // construct and return the json object (with metadata and data)
                    JsonObject jsonObject =
                            constructJsonObjectInternal(metadata, getObjectResponse.asUtf8String());
                    return Maybe.just(jsonObject);
                })
                .onErrorResumeNext(ex -> {
                    contextLogger.debug(
                            String.format("Error when getting ModeledObject for key relative %s",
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

        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        GetObjectRequest request = GetObjectRequest.builder()
                .bucket(bucket)
                .key(fullKey)
                .build();

        CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                s3AsyncClient.getObject(request, AsyncResponseTransformer.toBytes());

        Maybe<byte[]> action = ScheduledRxUtils.maybeFromFuture(moduleContext, completableFuture)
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
                            Map<String, String> metadata = new HashMap<>();
                            for (String key : metadataWithPrefix.keySet()) {
                                // schema-defined attributes will have "schema" prefix
                                // need to remove the prefix before returning
                                if (key.startsWith("schema-")) {
                                    String keyWithoutPrefix = key.substring("schema-".length());
                                    metadata.put(keyWithoutPrefix, metadataWithPrefix.get(key));
                                } else {
                                    metadata.put(key, metadataWithPrefix.get(key));
                                }
                            }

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
        Single<PutObjectResponse> action =
                doesObjectExistInternal(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative))
                        .flatMap(objectExists -> {
                            if (objectExists) {
                                return Single.error(keyAlreadyExistsException(keyRelative));
                            }

                            // validate jsonObject
                            String schemaId;
                            int schemaVersion;
                            boolean processNetworkIdExists = false;
                            try {
                                schemaId = getSchemaIdFromJsonObject(jsonObject);
                                schemaVersion = getSchemaVersionFromJsonObject(jsonObject);
                                Schema schema = schemaValidator.getSchema(schemaId, schemaVersion);
                                if (schema == null) {
                                    return Single.error(schemaNotFoundException(schemaId, schemaVersion));
                                }
                                if (schema.getDataNode().get(PROCESS_NETWORK_ID) != null) {
                                    processNetworkIdExists = true;
                                }
                                schemaValidator.validateData(schema, JsonUtils.fromString(jsonObject.toString()))
                                        .get();

                            } catch (Exception e) {
                                contextLogger.error(
                                        String.format("Schema validation failed for key:%s", keyRelative), e);
                                return Single.error(e);
                            }

                            // extract metadata
                            Map<String, String> metadata = new HashMap<>();
                            jsonObject.getMap().keySet().forEach(key -> {
                                if (key.equals(DATA_NODE)) {
                                    // try to search for partnerNodeId in "data" element
                                    String dataStr = jsonObject.getMap().get(DATA_NODE).toString();
                                    if (!(StringUtils.isEmpty(dataStr) && StringUtils.isBlank(dataStr))) {
                                        String partnerNodeId =
                                                JsonObject.fromJson(dataStr).get()
                                                        .getString(PARTNER_NODE_ID);
                                        // if found, add it to metadata
                                        if (!(StringUtils.isEmpty(partnerNodeId)
                                                && StringUtils.isBlank(partnerNodeId))) {
                                            metadata.put(PARTNER_NODE_ID, partnerNodeId);
                                        }
                                    }
                                } else {
                                    // add to metadata
                                    // prefix with "schema-" to differentiate from system-defined metadata
                                    metadata.put("schema-" + key,
                                            String.valueOf(jsonObject.getMap().get(key)));
                                }
                            });

                            // put ownerId
                            metadata.put(OWNER_ID, ownerId);
                            if (processNetworkIdExists && processNetworkId != null) {
                                metadata.put(PROCESS_NETWORK_ID, processNetworkId);
                            }


                            // prepare metadata to store in s3
                            Map<String, String> metadataToS3 = convertMetadataKeysToSnakeCase(metadata);

                            // get bytes
                            byte[] bytes = jsonObject.getJsonObject(DATA_NODE) != null
                                    ? jsonObject.getJsonObject(DATA_NODE).toBytes().get()
                                    : new JsonObject().toBytes().get();

                            return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                    "application/octet-stream", metadataToS3, false);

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

        // check if object exists
        Single<PutObjectResponse> action =
                getObjectMetadata(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative))
                        .flatMap(metadataFromS3 -> {
                            if (metadataFromS3 == null) {
                                return Single.error(keyRelativeNotFoundException(keyRelative));
                            }

                            // access control
                            metadataFromS3 = convertMetadataKeysToCamelCase(metadataFromS3);
                            // throw exception if user does not have access
                            if (!hasAccess(keyRelative, metadataFromS3, true)) {
                                return Single.error(accessDeniedException());
                            }

                            // need to remove the prefix "schema" in schema-defined attributes
                            Map<String, String> metadataFromS3WithPrefix =
                                    convertMetadataKeysToCamelCase(metadataFromS3);
                            metadataFromS3 = removeSchemaPrefixFromMetadata(metadataFromS3WithPrefix);

                            // validate jsonObject
                            String schemaId;
                            int schemaVersion;
                            boolean processNetworkIdExists = false;
                            try {
                                schemaId = getSchemaIdFromJsonObject(jsonObject);
                                schemaVersion = getSchemaVersionFromJsonObject(jsonObject);

                                // check if this is a valid schemaId and schemaVersion to update
                                isValidSchemaIdAndVersionForUpdate(schemaId, schemaVersion, metadataFromS3);

                                Schema schema = schemaValidator.getSchema(schemaId, schemaVersion);
                                if (schema == null) {
                                    return Single.error(schemaNotFoundException(schemaId, schemaVersion));
                                }
                                if (schema.getDataNode().get(PROCESS_NETWORK_ID) != null) {
                                    processNetworkIdExists = true;
                                }
                                schemaValidator.validateData(schema, JsonUtils.fromString(jsonObject.toString()))
                                        .get();

                            } catch (Exception e) {
                                contextLogger.error(
                                        String.format("Schema validation failed for key:%s", keyRelative), e);
                                return Single.error(e);
                            }

                            // extract metadata
                            Map<String, String> metadata = new HashMap<>();
                            jsonObject.getMap().keySet()
                                    .forEach(key -> {
                                        if (key.equals("data")) {
                                            // try to search for partnerNodeId in "data" element
                                            String dataStr = jsonObject.getMap().get("data").toString();
                                            if (!(StringUtils.isEmpty(dataStr) && StringUtils.isBlank(dataStr))) {
                                                String partnerNodeId =
                                                        JsonObject.fromJson(dataStr).get()
                                                                .getString(PARTNER_NODE_ID);
                                                // if found, add it to metadata
                                                if (!(StringUtils.isEmpty(partnerNodeId)
                                                        && StringUtils.isBlank(partnerNodeId))) {
                                                    metadata.put(PARTNER_NODE_ID, partnerNodeId);
                                                }
                                            }
                                        } else {
                                            // add to metadata
                                            // prefix with "schema-" to differentiate from system-defined metadata
                                            metadata.put("schema-" + key,
                                                    String.valueOf(jsonObject.getMap().get(key)));
                                        }
                                    });

                            // put ownerId
                            metadata.put(OWNER_ID, ownerId);
                            if (processNetworkIdExists && processNetworkId != null) {
                                metadata.put(PROCESS_NETWORK_ID, processNetworkId);
                            }

                            // prepare metadata to store in s3
                            Map<String, String> metadataToS3 = convertMetadataKeysToSnakeCase(metadata);

                            // get bytes
                            byte[] bytes = jsonObject.getJsonObject("data") != null
                                    ? jsonObject.getJsonObject("data").toBytes().get()
                                    : new JsonObject().toBytes().get();

                            return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                    "application/octet-stream", metadataToS3, true);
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
        Single<Boolean> action = getObjectMetadata(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative))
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

                    return deleteObjectInternal(s3TypeEnum, keyRelative);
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

        Single<List<String>> action = hasAccessToDeleteObjects(s3TypeEnum, keyRelatives)
                .flatMap(keysToDelete -> Observable.fromIterable(keysToDelete)
                        .flatMapSingle(keyToDelete -> deleteObjectInternal(s3TypeEnum, keyToDelete)
                                .map(isDeleted -> Pair.of(keyToDelete, isDeleted)))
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
     * @param s3TypeEnum   s3TypeEnum
     * @param keyRelatives a list of keys to check if the user has delete access
     * @return returns a list of keys the user has delete access
     */
    private Single<List<String>> hasAccessToDeleteObjects(S3TypeEnum s3TypeEnum, List<String> keyRelatives) {
        return Observable.fromIterable(keyRelatives)
                .filter(keyRelative -> {
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }
                    return true;
                })
                .flatMap(keyRelative -> {
                    String bucket = getBucketByType(s3TypeEnum);
                    String fullKey = generateKey(s3TypeEnum, keyRelative);
                    return getObjectMetadata(bucket, fullKey)
                            .map(metadata -> Pair.of(keyRelative, convertMetadataKeysToCamelCase(metadata)))
                            .filter(pair -> pair.getRight() != null)
                            .map(pair -> {
                                String key = pair.getLeft();
                                Map<String, String> metadata = pair.getRight();
                                return Pair.of(key, hasAccess(key, metadata));
                            })
                            .filter(Pair::getRight)
                            .map(Pair::getLeft).toObservable();
                }).toList();
    }


    /**
     * internal implementation (should be used for internal calls)
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return {@code Single<Boolean>}
     */
    private Single<Boolean> deleteObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Single.error(emptyKeyRelativeException());
        }

        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        return doesObjectExistInternal(bucket, fullKey)
                .flatMap(objectExists -> {
                    if (objectExists) {
                        DeleteObjectRequest request = DeleteObjectRequest.builder()
                                .bucket(bucket)
                                .key(fullKey)
                                .build();

                        CompletableFuture<DeleteObjectResponse> completableFuture = s3AsyncClient.deleteObject(request);
                        return ScheduledRxUtils.singleFromFuture(moduleContext, completableFuture)
                                .map(deleteObjectResponse -> true);
                    } else {
                        return Single.error(keyRelativeNotFoundException(keyRelative));
                    }
                });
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
