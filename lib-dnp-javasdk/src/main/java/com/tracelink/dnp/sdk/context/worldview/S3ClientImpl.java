package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.util.json.JsonUtils;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.services.s3.S3AsyncClient;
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
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.file.AccessDeniedException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.commons.lang3.StringUtils.isEmpty;


@SuppressWarnings({"unused", "WeakerAccess"})
public class S3ClientImpl extends BaseS3Client implements S3Client {

    private static final String PRESIGN_URL_POLICYNAME = "worldview.presignedURLpolicy";
    private final PolicyClient policyClient;
    private final EventClient eventClient;


    /**
     * Package-private Constructor. Use S3ClientBuilder with build() method
     *
     * @param vertx                  Vertx instance
     * @param headers                event headers
     * @param clientConfig           {@link AwsClientConfiguration}
     * @param s3Client               Aws S3 client
     * @param s3AsyncClient          Aws S3 async client
     * @param clientSchemaManager        ClientSchemaManager instance to validate modeled objects against the
     *                                   provided schema
     * @param policyClient           The PolicyClient to use for checking authz
     * @param solutionClient         The solutionClient to get the solutionId
     * @param eventClient            The eventClient to fetch schemas, models and business rules from MDM
     * @param wvFactGenerationConfig Wv Fact Generation Config
     * @param wvAccessControls       The access control parameters
     * @param contextLogger          context logger {@link ContextLogger}
     */
    S3ClientImpl(
            Vertx vertx,
            DnpHeaderData headers,
            AwsClientConfiguration clientConfig,
            software.amazon.awssdk.services.s3.S3Client s3Client,
            S3AsyncClient s3AsyncClient,
            WorldviewMetricRegistry worldviewMetricRegistry,
            ClientSchemaManager clientSchemaManager,
            PolicyClient policyClient,
            SolutionClient solutionClient,
            EventClient eventClient,
            MessageClient messageClient,
            RedisClient redisClient,
            WvFactGenerationConfig wvFactGenerationConfig,
            WvAccessControls wvAccessControls,
            ContextLogger contextLogger,
            ModuleContext moduleContext) {
        super(vertx, headers, s3Client, s3AsyncClient, clientConfig, contextLogger, clientSchemaManager,
                worldviewMetricRegistry, messageClient, redisClient, solutionClient, wvFactGenerationConfig,
                wvAccessControls, moduleContext);
        this.policyClient = policyClient;
        this.eventClient = eventClient;
    }

    /**
     * Use this builder to build an instance of this class.
     *
     * @return the S3ClientBuilder instance
     */
    public static S3ClientBuilder builder() {
        return new S3ClientBuilder();
    }

    /**
     * Build an instance of S3Client based on populated builder object.
     *
     * @param builder the S3ClientBuilder
     * @return S3Client
     * @throws IllegalStateException if builder is not ready
     */
    public static S3Client build(S3ClientBuilder builder) {
        if (!builder.isReady()) {
            throw new IllegalStateException(
                    "Cannot build S3ClientImpl, Builder incompletely populated:" + builder.toString());
        }
        return new S3ClientImpl(builder.getVertx(),
                builder.getDnpHeaderData(),
                builder.getAwsClientConfiguration(),
                builder.getS3Client(),
                builder.getS3AsyncClient(),
                builder.getWorldviewMetricRegistry(),
                builder.getClientSchemaManager(),
                builder.getPolicyClient(),
                builder.getSolutionClient(),
                builder.getEventClient(),
                builder.getMessageClient(),
                builder.getRedisClient(),
                builder.getWvFactGenerationConfig(),
                builder.getWvAccessControls(),
                builder.getContextLogger(),
                builder.getModuleContext());
    }

    /**
     * Build an instance of S3Client based on populated builder object.
     *
     * @param builder the S3ClientBuilder
     * @return S3Client
     */
    public static S3Client buildNoPolicyClient(S3ClientBuilder builder) {
        if (!builder.isReadyNoPolicyClient()) {
            throw new IllegalStateException(
                    "Cannot build S3ClientImpl, Builder incompletely populated:" + builder.toString());
        }
        return new S3ClientImpl(builder.getVertx(),
                builder.getDnpHeaderData(),
                builder.getAwsClientConfiguration(),
                builder.getS3Client(),
                builder.getS3AsyncClient(),
                builder.getWorldviewMetricRegistry(),
                builder.getClientSchemaManager(),
                builder.getPolicyClient(),
                builder.getSolutionClient(),
                builder.getEventClient(),
                builder.getMessageClient(),
                builder.getRedisClient(),
                builder.getWvFactGenerationConfig(),
                builder.getWvAccessControls(),
                builder.getContextLogger(),
                builder.getModuleContext());
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Boolean doesObjectExist(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.debug("Invoked doesObjectExist on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        return incrementCounterAndGetTimer(S3MetricsEnum.DOES_OBJECT_EXISTS)
                .mapTry(timer -> timer.record(() -> super.doesObjectExistBlocking(s3TypeEnum, keyRelative)))
                .getOrElseGet(throwable -> false);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<ListObjectsV2Response> listObjects(S3TypeEnum s3TypeEnum, String keyRelative, S3Options s3Options) {
        contextLogger.debug("Invoked listObjects on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        return incrementCounterAndGetTimer(S3MetricsEnum.LIST_OBJECTS).flatMap(timer -> timer.record(() -> {
            int maxKeysToList = 1000; // default value
            if (s3Options != null) {
                int maxKeysToListFromS3Options = s3Options.getMaxKeysToList();
                if (maxKeysToListFromS3Options > 0 && maxKeysToListFromS3Options < 1000) {
                    maxKeysToList = maxKeysToListFromS3Options;
                }
            }

            // handle empty relativeKey
            String finalKeyRelative = "";
            if (!isEmpty(keyRelative)) {
                finalKeyRelative = keyRelative;
            }

            int finalMaxKeysToList = maxKeysToList;
            return ScheduledRxUtils.tryFromSingle(listObjectsInternal(
                    s3TypeEnum,
                    finalKeyRelative,
                    finalMaxKeysToList,
                    null));
        }));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<ListObjectsV2Response> listNextBatchOfObjects(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            String continuationToken,
            S3Options s3Options) {
        contextLogger.debug("Invoked listNextBatchOfObjects on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        return incrementCounterAndGetTimer(S3MetricsEnum.LIST_NEXT_BATCH_OF_OBJECTS).flatMap(t -> t.record(() -> {
            int maxKeysToList = 1000; // default value
            if (s3Options != null) {
                int maxKeysToListFromS3Options = s3Options.getMaxKeysToList();
                if (maxKeysToListFromS3Options > 0 && maxKeysToListFromS3Options < 1000) {
                    maxKeysToList = maxKeysToListFromS3Options;
                }
            }

            // handle empty relativeKey
            String finalKeyRelative = "";
            if (!isEmpty(keyRelative)) {
                finalKeyRelative = keyRelative;
            }

            int finalMaxKeysToList = maxKeysToList;
            return ScheduledRxUtils.tryFromSingle(listObjectsInternal(
                    s3TypeEnum,
                    finalKeyRelative,
                    finalMaxKeysToList,
                    continuationToken));
        }));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<JsonObject> getModeledObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.debug("Invoked getObject on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        return incrementCounterAndGetTimer(S3MetricsEnum.GET_MODELED_OBJECT)
                .flatMap(timer -> timer.record(() -> Try.of(() -> {
                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }

                    String bucket = getBucketByType(s3TypeEnum);
                    String fullKey = generateKey(s3TypeEnum, keyRelative);
                    GetObjectRequest request = GetObjectRequest.builder()
                            .bucket(bucket)
                            .key(fullKey)
                            .build();

                    ResponseBytes<GetObjectResponse> getObjectResponse =
                            s3Client.getObject(request, ResponseTransformer.toBytes());

                    // access control
                    Map<String, String> metadata = S3Utils.convertMetadataKeysToCamelCase(
                            getObjectResponse.response().metadata());
                    // return null if user does not have access
                    if (!hasAccess(keyRelative, true, metadata)) {
                        return null;
                    }

                    // construct and return the json object (with metadata and data)
                    return S3Utils.constructJsonObjectInternal(
                            contextLogger, metadata, getObjectResponse.asUtf8String());
                })));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<byte[]> getUnmodeledObjectAsBytes(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.debug("Invoked getObjectAsBytes on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        return incrementCounterAndGetTimer(S3MetricsEnum.GET_UNMODELED_OBJECT_AS_BYTES)
                .flatMap(timer -> timer.record(() -> Try.of(() -> {
                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }

                    String bucket = getBucketByType(s3TypeEnum);
                    String fullKey = generateKey(s3TypeEnum, keyRelative);
                    GetObjectRequest request = GetObjectRequest.builder()
                            .bucket(bucket)
                            .key(fullKey)
                            .build();

                    ResponseBytes<GetObjectResponse> getObjectResponse =
                            s3Client.getObject(request, ResponseTransformer.toBytes());

                    // access control
                    Map<String, String> metadata = S3Utils.convertMetadataKeysToCamelCase(
                            getObjectResponse.response().metadata());
                    // return null if user does not have access
                    if (!hasAccess(keyRelative, false, metadata)) {
                        return null;
                    }

                    return getObjectResponse.asByteArray();
                })));
    }

    /**
     * This function was created for the specific use that system apps will need to read from NOS' S3 in order to get
     *  the solution id. In general, one should use getUnmodeledObjectAsBytes instead
     * @param s3TypeEnum       - s3TypeEnum
     * @param keyRelative      - key relative
     * @param application      - the target application to read S3 data from
     * @return the unmodeled object as bytes for the target application
     */
    public Try<byte[]> getUnmodeledObjectAsBytesForTargetApplication(S3TypeEnum s3TypeEnum,
                                                                     String keyRelative,
                                                                     String application) {
        contextLogger.debug("Invoked getObjectAsBytes on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        return incrementCounterAndGetTimer(S3MetricsEnum.GET_UNMODELED_OBJECT_AS_BYTES)
                .flatMap(timer -> timer.record(() -> Try.of(() -> {
                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }

                    String bucket = getBucketByType(s3TypeEnum);
                    String fullKey = generateKeyForTargetApplication(s3TypeEnum, keyRelative, application);
                    GetObjectRequest request = GetObjectRequest.builder()
                            .bucket(bucket)
                            .key(fullKey)
                            .build();

                    ResponseBytes<GetObjectResponse> getObjectResponse =
                            s3Client.getObject(request, ResponseTransformer.toBytes());

                    // access control
                    Map<String, String> metadata = S3Utils.convertMetadataKeysToCamelCase(
                            getObjectResponse.response().metadata());
                    // return null if user does not have access
                    if (!hasAccess(keyRelative, false, metadata)) {
                        return null;
                    }

                    return getObjectResponse.asByteArray();
                })));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<Map<String, String>> getMetadata(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.debug("Invoked getMetadata on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        return incrementCounterAndGetTimer(S3MetricsEnum.GET_METADATA)
                .flatMap(timer -> timer.record(() -> Try.of(() -> {
                    Map<String, String> metadataFromS3 =
                            getObjectMetadataBlocking(getBucketByType(s3TypeEnum),
                                    generateKey(s3TypeEnum, keyRelative));

                    // access control
                    Map<String, String> metadataWithPrefix = S3Utils.convertMetadataKeysToCamelCase(
                            metadataFromS3);
                    Map<String, String> metadata = new HashMap<>();
                    for (String key : metadataWithPrefix.keySet()) {
                        // schema-defined attributes will have "schema" prefix
                        // need to remove the prefix before returning
                        if (key.startsWith(SCHEMA_PREFIX)) {
                            String keyWithoutPrefix = key.substring(SCHEMA_PREFIX.length());
                            metadata.put(keyWithoutPrefix, metadataWithPrefix.get(key));
                        } else {
                            metadata.put(key, metadataWithPrefix.get(key));
                        }
                    }

                    // return null if user does not have access
                    if (!hasAccess(keyRelative, metadata)) {
                        return null;
                    }

                    return metadata;
                }).recover(ex -> {
                    contextLogger.error(
                            String.format("Error when getting metadata for key relative %s", keyRelative), ex);
                    return null;
                })));

    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<PutObjectResponse> putModeledObject(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            JsonObject jsonObject,
            S3Options s3Options) {
        contextLogger.debug("Invoked putObject on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        return incrementCounterAndGetTimer(S3MetricsEnum.PUT_MODELED_OBJECT)
                .flatMap(timer -> timer.record(() -> Try.of(() -> {
                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }

                    // check if object already exists
                    boolean objectExists = doesObjectExistBlocking(s3TypeEnum, keyRelative);
                    if (objectExists) {
                        throw (keyAlreadyExistsException(keyRelative));
                    }

                    // validate jsonObject
                    String schemaId;
                    int schemaVersion;
                    try {
                        schemaId = getSchemaIdFromJsonObject(jsonObject);
                        schemaVersion = getSchemaVersionFromJsonObject(jsonObject);
                        Schema schema = clientSchemaManager.getSchema(schemaId, schemaVersion).isEmpty()
                                ? null : clientSchemaManager.getSchema(schemaId, schemaVersion).get();
                        if (schema == null) {
                            throw (schemaNotFoundException(schemaId, schemaVersion));
                        }
                        clientSchemaManager.validateData(schema, JsonUtils.fromString(jsonObject.toString()),
                                false).get();

                    } catch (Exception e) {
                        contextLogger.error(String.format("Schema validation failed for key:%s", keyRelative), e);
                        throw (e);
                    }

                    // extract metadata
                    Map<String, String> metadata = new HashMap<>();
                    jsonObject.getMap().keySet()
                            .forEach(key -> {
                                if (key.equals("data")) {
                                    // try to search for partnerNetworkNodeId in "data" element
                                    String dataStr = jsonObject.getMap().get("data").toString();
                                    if (!(StringUtils.isEmpty(dataStr) && StringUtils.isBlank(dataStr))) {
                                        String partnerNetworkNodeId =
                                                JsonObject.fromJson(dataStr).get().getString(PARTNER_NETWORK_NODE_ID);
                                        // if found, add it to metadata
                                        if (!(StringUtils.isEmpty(partnerNetworkNodeId)
                                                && StringUtils.isBlank(partnerNetworkNodeId))) {
                                            metadata.put(PARTNER_NETWORK_NODE_ID, partnerNetworkNodeId);
                                        }
                                    }
                                } else {
                                    // add to metadata
                                    // prefix with "schema-" to differentiate from system-defined metadata
                                    metadata.put(SCHEMA_PREFIX + key, String.valueOf(jsonObject.getMap().get(key)));
                                }
                            });

                    // put ownerId
                    metadata.put(OWNER_ID, ownerId);

                    // prepare metadata to store in s3
                    Map<String, String> metadataToS3 = Utils.convertMetadataKeysToSnakeCase(metadata);

                    // get bytes
                    byte[] bytes = Try.of(() -> jsonObject.getJsonObject("data"))
                            .getOrElseGet(throwable -> JsonObject.fromJson("").get()).toBytes().get();
                    return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                            "application/octet-stream", metadataToS3, false);
                }).get()));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<PutObjectResponse> putUnmodeledObjectAsBytes(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            byte[] bytes,
            S3Options s3Options) {
        contextLogger.debug("Invoked putObjectAsBytes on S3Client, s3TypeEnum:{} keyRelative:{}",
                s3TypeEnum, keyRelative);
        return incrementCounterAndGetTimer(S3MetricsEnum.PUT_UNMODELED_OBJECT_AS_BYTES)
                .flatMap(timer -> timer.record(() -> Try.of(() -> {
                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }

                    // check if object already exists
                    boolean objectExists = doesObjectExistBlocking(s3TypeEnum, keyRelative);
                    if (objectExists) {
                        throw keyAlreadyExistsException(keyRelative);
                    }

                    // prepare metadata to store in s3
                    Map<String, String> metadata = new HashMap<>();
                    if (s3Options != null && s3Options.getMetadataForUnmodeledObject() != null) {
                        metadata = s3Options.getMetadataForUnmodeledObject();
                    }
                    // put ownerId
                    metadata.put(OWNER_ID, ownerId);

                    return putObjectInternal(s3TypeEnum, keyRelative, bytes, "application/octet-stream",
                            Utils.convertMetadataKeysToSnakeCase(metadata), false);
                }).get()));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<PutObjectResponse> updateModeledObject(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            JsonObject jsonObject,
            S3Options s3Options) {
        contextLogger.debug("Invoked updateObject on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        return incrementCounterAndGetTimer(S3MetricsEnum.UPDATE_MODELED_OBJECT)
                .flatMap(timer -> timer.record(() -> Try.of(() -> {
                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }

                    // check if object exists
                    Map<String, String> metadataFromS3 =
                            getObjectMetadataBlocking(getBucketByType(s3TypeEnum),
                                    generateKey(s3TypeEnum, keyRelative));
                    if (metadataFromS3 == null) {
                        throw keyRelativeNotFoundException(keyRelative);
                    }

                    // access control
                    metadataFromS3 = S3Utils.convertMetadataKeysToCamelCase(metadataFromS3);
                    // throw exception if user does not have access
                    if (!hasAccess(keyRelative, true, metadataFromS3)) {
                        throw accessDeniedException();
                    }

                    // need to remove the prefix "schema" in schema-defined attributes
                    Map<String, String> metadataFromS3WithPrefix = S3Utils.convertMetadataKeysToCamelCase(
                            metadataFromS3);
                    metadataFromS3 = removeSchemaPrefixFromMetadata(metadataFromS3WithPrefix);

                    // validate jsonObject
                    String schemaId;
                    int schemaVersion;
                    try {
                        schemaId = getSchemaIdFromJsonObject(jsonObject);
                        schemaVersion = getSchemaVersionFromJsonObject(jsonObject);

                        // check if this is a valid schemaId and schemaVersion to update
                        isValidSchemaIdAndVersionForUpdate(schemaId, schemaVersion, metadataFromS3);

                        Schema schema = clientSchemaManager.getSchema(schemaId, schemaVersion).isEmpty()
                                ? null : clientSchemaManager.getSchema(schemaId, schemaVersion).get();
                        if (schema == null) {
                            throw (schemaNotFoundException(schemaId, schemaVersion));
                        }
                        clientSchemaManager.validateData(schema, JsonUtils.fromString(jsonObject.toString()),
                                false).get();

                    } catch (Exception e) {
                        contextLogger.error(String.format("Schema validation failed for key:%s", keyRelative), e);
                        throw (e);
                    }

                    // extract metadata
                    Map<String, String> metadata = new HashMap<>();
                    jsonObject.getMap().keySet()
                            .forEach(key -> {
                                if (key.equals("data")) {
                                    // try to search for partnerNetworkNodeId in "data" element
                                    String dataStr = jsonObject.getMap().get("data").toString();
                                    if (!(StringUtils.isEmpty(dataStr) && StringUtils.isBlank(dataStr))) {
                                        String partnerNetworkNodeId =
                                                JsonObject.fromJson(dataStr).get().getString(PARTNER_NETWORK_NODE_ID);
                                        // if found, add it to metadata
                                        if (!(StringUtils.isEmpty(partnerNetworkNodeId)
                                                && StringUtils.isBlank(partnerNetworkNodeId))) {
                                            metadata.put(PARTNER_NETWORK_NODE_ID, partnerNetworkNodeId);
                                        }
                                    }
                                } else {
                                    // add to metadata
                                    // prefix with "schema-" to differentiate from system-defined metadata
                                    metadata.put(SCHEMA_PREFIX + key, String.valueOf(jsonObject.getMap().get(key)));
                                }
                            });

                    // put ownerId
                    metadata.put(OWNER_ID, ownerId);

                    // prepare metadata to store in s3
                    Map<String, String> metadataToS3 = Utils.convertMetadataKeysToSnakeCase(metadata);

                    // get bytes
                    byte[] bytes = jsonObject.getJsonObject("data") != null
                            ? jsonObject.getJsonObject("data").toBytes().get()
                            : new JsonObject().toBytes().get();

                    return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                            "application/octet-stream", metadataToS3, true);
                }).get()));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<PutObjectResponse> updateUnmodeledObjectAsBytes(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            byte[] bytes,
            S3Options s3Options) {
        contextLogger.debug("Invoked updateObjectAsBytes on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        return incrementCounterAndGetTimer(S3MetricsEnum.PUT_UNMODELED_OBJECT_AS_BYTES)
                .flatMap(timer -> timer.record(() -> Try.of(() -> {
                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }

                    // check if object exists
                    Map<String, String> metadataFromS3 =
                            getObjectMetadataBlocking(getBucketByType(s3TypeEnum),
                                    generateKey(s3TypeEnum, keyRelative));
                    if (metadataFromS3 == null) {
                        throw keyRelativeNotFoundException(keyRelative);
                    }

                    // access control
                    metadataFromS3 = S3Utils.convertMetadataKeysToCamelCase(metadataFromS3);
                    // throw exception if user does not have  access
                    if (!hasAccess(keyRelative, false, metadataFromS3)) {
                        throw accessDeniedException();
                    }

                    // create metadata and add ownerId
                    Map<String, String> metadata = new HashMap<>();
                    if (s3Options != null && s3Options.getMetadataForUnmodeledObject() != null) {
                        metadata = s3Options.getMetadataForUnmodeledObject();
                    }
                    metadata.put(OWNER_ID, ownerId);

                    // prepare metadata to store in s3
                    Map<String, String> metadataToS3 = Utils.convertMetadataKeysToSnakeCase(metadata);

                    return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                            "application/octet-stream", metadataToS3, true);
                }).get()));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<Boolean> deleteObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.debug("Invoked deleteObject on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        return incrementCounterAndGetTimer(S3MetricsEnum.DELETE_OBJECT)
                .flatMap(timer -> timer.record(() -> Try.of(() -> {
                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }

                    // check if object exists
                    Map<String, String> metadataFromS3 =
                            getObjectMetadataBlocking(getBucketByType(s3TypeEnum),
                                    generateKey(s3TypeEnum, keyRelative));
                    if (metadataFromS3 == null) {
                        throw keyRelativeNotFoundException(keyRelative);
                    }

                    // access control
                    metadataFromS3 = S3Utils.convertMetadataKeysToCamelCase(metadataFromS3);
                    // throw exception if user does not have access
                    if (!hasAccess(keyRelative, metadataFromS3)) {
                        throw accessDeniedException();
                    }

                    return deleteObjectInternal(s3TypeEnum, keyRelative);
                }).get()));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<List<String>> deleteObjects(S3TypeEnum s3TypeEnum, List<String> keyRelatives) {
        contextLogger.debug("Invoked deleteObjects on S3Client, s3TypeEnum:{}, keyRelatives:{}",
                s3TypeEnum, keyRelatives);
        return incrementCounterAndGetTimer(S3MetricsEnum.DELETE_OBJECTS)
                .flatMap(timer -> timer.record(() -> {
                    List<String> deletedKeys = new ArrayList<>();
                    return Try.of(() -> {
                        for (String keyRelative : keyRelatives) {
                            if (!isEmpty(keyRelative)) {

                                // check if object exists
                                Map<String, String> metadataFromS3 =
                                        getObjectMetadataBlocking(getBucketByType(s3TypeEnum),
                                                generateKey(s3TypeEnum, keyRelative));
                                if (metadataFromS3 != null) {

                                    // access control
                                    metadataFromS3 = S3Utils.convertMetadataKeysToCamelCase(
                                            metadataFromS3);
                                    // throw exception if user does not have access
                                    if (!hasAccess(keyRelative, metadataFromS3)) {
                                        contextLogger.error(
                                                String.format("User does not have access to delete a key while "
                                                                + "deleting multiple objects (deleteObjects). "
                                                                + "Key:%s",
                                                        keyRelative));
                                        throw new AccessDeniedException("Access Denied! "
                                                + "Failed to delete key:" + keyRelative);
                                    } else {
                                        // delete the object
                                        boolean deleteStatus = deleteObjectInternal(s3TypeEnum, keyRelative).get();
                                        if (deleteStatus) {
                                            deletedKeys.add(keyRelative);
                                        } else {
                                            contextLogger.error(String.format("Failed to delete a key in S3 "
                                                            + "while deleting multiple objects (deleteObjects). Key:%s",
                                                    keyRelative));
                                        }
                                    }

                                } else {
                                    contextLogger.error(String.format("Key not found "
                                            + "while deleting multiple objects (deleteObjects). Key:%s", keyRelative));
                                }
                            }
                        }
                        return deletedKeys;
                    });
                }));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<String> getPresignedUrl(S3TypeEnum s3TypeEnum, String keyRelative, int signatureDurationInMinutes) {
        contextLogger.debug("Invoked getPresignedUrl on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        return incrementCounterAndGetTimer(S3MetricsEnum.GET_PRE_SIGNED_URL)
                .flatMap(timer -> timer.record(() -> ScheduledRxUtils.tryFromSingle(getPresignedUrlInternal(
                        s3TypeEnum, keyRelative, signatureDurationInMinutes, null))));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<byte[]> getPresignedObjectBytes(String presignedUrl) {
        contextLogger.debug("Invoked getPresignedObjectBytes on S3Client, presignedUrl:{}", presignedUrl);
        return incrementCounterAndGetTimer(S3MetricsEnum.GET_PRE_SIGNED_OBJECT_AS_BYTES)
                .flatMap(timer -> timer.record(() ->
                        Try.of(() -> {
                            HttpRequest request = HttpRequest.newBuilder()
                                    .uri(new URI(presignedUrl))
                                    .GET()
                                    .build();

                            HttpResponse<InputStream> httpResponse = HttpClient.newBuilder()
                                    .build()
                                    .send(request, HttpResponse.BodyHandlers.ofInputStream());

                            return IOUtils.toByteArray(httpResponse.body());
                        }).filter(byteResponse -> byteResponse != null && byteResponse.length > 0)));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<CreateMultipartUploadResponse> createMultipartUpload(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.debug(
                "Invoked createMultipartUpload on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        return incrementCounterAndGetTimer(S3MetricsEnum.CREATE_MULTIPART_UPLOAD)
                .flatMap(timer -> timer.record(() -> {
                    CreateMultipartUploadRequest createMultipartUploadRequest = CreateMultipartUploadRequest.builder()
                            .bucket(getBucketByType(s3TypeEnum))
                            .key(generateKey(s3TypeEnum, keyRelative))
                            .build();

                    return Try.of(() -> s3Client.createMultipartUpload(createMultipartUploadRequest));
                }));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<CompletedPart> uploadPart(S3TypeEnum s3TypeEnum,
                                         String keyRelative,
                                         ByteBuffer buffer,
                                         Integer partNumber,
                                         String uploadId) {
        contextLogger.debug(
                "Invoked uploadPart on S3Client, s3TypeEnum:{}, keyRelative:{}, partNumber:{}, uploadId:{}",
                s3TypeEnum, keyRelative, partNumber, uploadId);
        return incrementCounterAndGetTimer(S3MetricsEnum.UPLOAD_PART)
                .flatMap(timer -> timer.record(() -> {
                    UploadPartRequest uploadPartRequest = UploadPartRequest.builder()
                            .bucket(getBucketByType(s3TypeEnum))
                            .key(generateKey(s3TypeEnum, keyRelative))
                            .uploadId(uploadId)
                            .partNumber(partNumber)
                            .build();

                    return Try.of(CompletedPart.builder()
                            .partNumber(partNumber)
                            .eTag(s3Client
                                    .uploadPart(uploadPartRequest, RequestBody.fromByteBuffer(buffer))
                                    .eTag())::build);
                }));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<CompleteMultipartUploadResponse> completeMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                        String keyRelative,
                                                                        Collection<CompletedPart> parts,
                                                                        String uploadId) {
        contextLogger.debug(
                "Invoked completeMultipartUpload on S3Client, s3TypeEnum:{}, keyRelative:{}, uploadId:{}",
                s3TypeEnum, keyRelative, uploadId);
        return incrementCounterAndGetTimer(S3MetricsEnum.COMPLETE_MULTIPART_UPLOAD)
                .flatMap(timer -> timer.record(() -> {
                    CompletedMultipartUpload completedMultipartUpload =
                            CompletedMultipartUpload.builder().parts(parts).build();

                    CompleteMultipartUploadRequest completeMultipartUploadRequest =
                            CompleteMultipartUploadRequest.builder()
                                    .bucket(getBucketByType(s3TypeEnum))
                                    .key(generateKey(s3TypeEnum, keyRelative))
                                    .uploadId(uploadId)
                                    .multipartUpload(completedMultipartUpload).build();

                    return Try.of(() -> s3Client.completeMultipartUpload(completeMultipartUploadRequest));
                }));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<AbortMultipartUploadResponse> abortMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                  String keyRelative,
                                                                  String uploadId) {
        contextLogger.debug(
                "Invoked abortMultipartUpload on S3Client, s3TypeEnum:{}, keyRelative:{}, uploadId:{}",
                s3TypeEnum, keyRelative, uploadId);
        return incrementCounterAndGetTimer(S3MetricsEnum.ABORT_MULTIPART_UPLOAD)
                .flatMap(timer -> timer.record(() -> {
                    AbortMultipartUploadRequest abortMultipartUploadRequest =
                            AbortMultipartUploadRequest.builder()
                                    .bucket(getBucketByType(s3TypeEnum))
                                    .key(generateKey(s3TypeEnum, keyRelative))
                                    .uploadId(uploadId)
                                    .build();

                    return Try.of(() -> s3Client.abortMultipartUpload(abortMultipartUploadRequest));
                }));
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
     * @return {@code Try<PutObjectResponse>}
     */
    private Try<PutObjectResponse> putObjectInternal(
            S3TypeEnum s3TypeEnum, String keyRelative, byte[] bytes, String
            contentEncoding, Map<String, String> metadata, Boolean update) {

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

        // handle server side encryption
        String bucketType = StringUtils.substringAfterLast(bucket, "-");
        if (bucketMap.get(bucketType).getServerSideEncryption()) {
            builderRequest.serverSideEncryption(ServerSideEncryption.AES256);
        }

        // build and execute the request
        PutObjectRequest request = builderRequest.build();
        RequestBody body = RequestBody.fromBytes(bytes);

        return Try.of(() -> s3Client.putObject(request, RequestBody.fromBytes(bytes)));
    }


    /**
     * internal implementation (should be used for internal calls)
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return {@code Try<Boolean>}
     */
    private Try<Boolean> deleteObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Try.failure(emptyKeyRelativeException());
        }

        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        if (doesObjectExistBlocking(s3TypeEnum, keyRelative)) {
            DeleteObjectRequest request = DeleteObjectRequest.builder()
                    .bucket(bucket)
                    .key(fullKey)
                    .build();

            return Try.of(() -> {
                DeleteObjectResponse deleteObjectResponse = s3Client.deleteObject(request);
                return true;
            });
        } else {
            return Try.failure(keyRelativeNotFoundException(keyRelative));
        }
    }

    private Try<Counter> getCounter(S3MetricsEnum s3MetricsEnum) {
        return Try.of(() -> worldviewMetricRegistry.getCounter(S3MetricsEnum.LIST_OBJECTS))
                .onFailure(e -> contextLogger.warn("S3ClientImpl: Failed to get counter for " + s3MetricsEnum, e));
    }

    private Try<Timer> getTimer(S3MetricsEnum s3MetricsEnum) {
        return Try.of(() -> worldviewMetricRegistry.getTimer(S3MetricsEnum.LIST_OBJECTS))
                .onFailure(e -> contextLogger.warn("S3ClientImpl: Failed to get timer for " + s3MetricsEnum, e));
    }

    private Try<Timer> incrementCounterAndGetTimer(S3MetricsEnum s3MetricsEnum) {
        return getCounter(s3MetricsEnum).flatMap(counter -> {
            counter.increment();
            return getTimer(s3MetricsEnum);
        });
    }
}
