package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.s3.ListS3ObjectsResponse;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.Schema;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.util.json.JsonUtils;
import io.reactivex.Single;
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

    // event headers
    EventHeaders headers;

    // S3 metrics
    S3MetricRegistry metricRegistry;

    // app schemas
    List<String> appSchemas;

    // schema validator
    SchemaValidator schemaValidator;

    /**
     * Constructor
     *
     * @param headers         event headers
     * @param clientConfig    {@link AwsClientConfiguration}
     * @param s3Client        Aws S3 client
     * @param s3AsyncClient   Aws S3 async client
     * @param metricRegistry  S3 Metric Registry
     * @param schemaValidator SchemaValidator instance to validate modeled objects against the provided schema
     * @param contextLogger   context logger {@link ContextLogger}
     */
    public S3ClientImpl(
            EventHeaders headers,
            AwsClientConfiguration clientConfig,
            software.amazon.awssdk.services.s3.S3Client s3Client,
            S3AsyncClient s3AsyncClient,
            S3MetricRegistry metricRegistry,
            SchemaValidator schemaValidator,
            ContextLogger contextLogger) {
        super(headers, clientConfig, s3Client, s3AsyncClient, contextLogger);
        this.metricRegistry = metricRegistry;
        this.schemaValidator = schemaValidator;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Boolean doesObjectExist(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info("Invoked doesObjectExist on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.DOES_OBJECT_EXISTS).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.DOES_OBJECT_EXISTS).get()
                .record(() -> super.doesObjectExistInternal(s3TypeEnum, keyRelative));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<JsonObject> getModeledObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info("Invoked getObject on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.GET_OBJECT).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.GET_OBJECT).get()
                .record(() -> Try.of(() -> {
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
                    Map<String, String> metadata =
                            convertMetadataKeysToCamelCase(getObjectResponse.response().metadata());
                    // return null if access control is enabled and user does not have read access
                    if (isAccessControlEnabled() && !hasAccess(keyRelative, metadata)) {
                        return null;
                    }

                    // construct and return the json object (with metadata and data)
                    return constructJsonObjectInternal(metadata, getObjectResponse.asUtf8String());
                }));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<byte[]> getUnmodeledObjectAsBytes(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info("Invoked getObjectAsBytes on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.GET_OBJECT_AS_BYTES).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.GET_OBJECT_AS_BYTES).get()
                .record(() -> Try.of(() -> {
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
                    Map<String, String> metadata =
                            convertMetadataKeysToCamelCase(getObjectResponse.response().metadata());
                    if (isAccessControlEnabled() && !hasAccess(keyRelative, metadata)) {
                        return null;
                    }

                    return getObjectResponse.asByteArray();
                }));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<Map<String, String>> getMetadata(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info("Invoked getMetadata on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.GET_METADATA).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.GET_METADATA).get()
                .record(() -> Try.of(() -> {
                    Map<String, String> metadataFromS3 = getObjectMetadataInternal(s3TypeEnum, keyRelative);
                    if (metadataFromS3 == null) {
                        contextLogger.error(String.format("Key:%s does not exists", keyRelative));
                        return null;
                    }

                    // access control
                    Map<String, String> metadataWithPrefix = convertMetadataKeysToCamelCase(metadataFromS3);
                    Map<String, String> metadata = new HashMap<>();
                    for (String key : metadataWithPrefix.keySet()) {
                        // schema-defined attributes will have "schema" prefix
                        // need to remove the prefix before returning
                        if (key.startsWith("schema-")) {
                            String keyWithoutPrefix = key.split("schema-")[1];
                            metadata.put(keyWithoutPrefix, metadataWithPrefix.get(key));
                        } else {
                            metadata.put(key, metadataWithPrefix.get(key));
                        }
                    }

                    // return empty if access control is enabled and user does not have read access
                    if (isAccessControlEnabled() && !hasAccess(keyRelative, metadata)) {
                        return null;
                    }

                    return metadata;
                }));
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
        contextLogger.info("Invoked putObject on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.PUT_OBJECT).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.PUT_OBJECT).get()
                .record(() -> Try.of(() -> {
                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }

                    // check if object already exists
                    boolean objectExists = doesObjectExistInternal(s3TypeEnum, keyRelative);
                    if (objectExists) {
                        throw (keyAlreadyExistsException(keyRelative));
                    }

                    // validate jsonObject
                    String schemaId;
                    int schemaVersion;
                    try {
                        schemaId = getSchemaIdFromJsonObject(jsonObject);
                        schemaVersion = getSchemaVersionFromJsonObject(jsonObject);
                        Schema schema = schemaValidator.getSchema(schemaId, schemaVersion);
                        if (schema == null) {
                            throw (schemaNotFoundException(schemaId, schemaVersion));
                        }
                        schemaValidator.validateData(schema, JsonUtils.fromString(jsonObject.toString())).get();

                    } catch (Exception e) {
                        contextLogger.error(String.format("Schema validation failed for key:%s", keyRelative), e);
                        throw (e);
                    }

                    // extract metadata
                    Map<String, String> metadata = new HashMap<>();
                    jsonObject.getMap().keySet()
                            .forEach(key -> {
                                if (key.equals("data")) {
                                    // try to search for partnerId in "data" element
                                    String dataStr = jsonObject.getMap().get("data").toString();
                                    if (!(StringUtils.isEmpty(dataStr) && StringUtils.isBlank(dataStr))) {
                                        String partnerId =
                                                JsonObject.fromJson(dataStr).get().getString("partnerId");
                                        // if found, add it to metadata
                                        if (!(StringUtils.isEmpty(partnerId)
                                                && StringUtils.isBlank(partnerId))) {
                                            metadata.put("partnerId", partnerId);
                                        }
                                    }
                                } else {
                                    // add to metadata
                                    // prefix with "schema-" to differentiate from system-defined metadata
                                    metadata.put("schema-" + key, String.valueOf(jsonObject.getMap().get(key)));
                                }
                            });

                    // put ownerId
                    metadata.put("ownerId", ownerId);

                    // prepare metadata to store in s3
                    Map<String, String> metadataToS3 = convertMetadataKeysToSnakeCase(metadata);

                    // get bytes
                    byte[] bytes = Try.of(() -> jsonObject.getJsonObject("data"))
                            .getOrElseGet(throwable -> JsonObject.fromJson("").get()).toBytes().get();
                    return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                            "application/octet-stream", metadataToS3, false);
                }).get());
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
        contextLogger.info("Invoked putObjectAsBytes on S3Client, s3TypeEnum:{} keyRelative:{}",
                s3TypeEnum, keyRelative);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.PUT_OBJECT_AS_BYTES).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.PUT_OBJECT_AS_BYTES).get()
                .record(() -> Try.of(() -> {
                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }

                    // check if object already exists
                    boolean objectExists = doesObjectExistInternal(s3TypeEnum, keyRelative);
                    if (objectExists) {
                        throw keyAlreadyExistsException(keyRelative);
                    }

                    // prepare metadata to store in s3
                    Map<String, String> metadata = s3Options.getMetadataForUnmodeledObject() != null
                            ? s3Options.getMetadataForUnmodeledObject()
                            : new HashMap<>();
                    // put ownerId
                    metadata.put("ownerId", ownerId);

                    return putObjectInternal(s3TypeEnum, keyRelative, bytes, "application/octet-stream",
                            convertMetadataKeysToSnakeCase(metadata), false);
                }).get());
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
        contextLogger.info("Invoked updateObject on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.UPDATE_OBJECT).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.UPDATE_OBJECT).get()
                .record(() -> Try.of(() -> {
                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }

                    // check if object exists
                    Map<String, String> metadataFromS3 = getObjectMetadataInternal(s3TypeEnum, keyRelative);
                    if (metadataFromS3 == null) {
                        throw keyRelativeNotFoundException(keyRelative);
                    }

                    // access control
                    metadataFromS3 = convertMetadataKeysToCamelCase(metadataFromS3);
                    // throw exception if access control is enabled and user does not have update access
                    if (isAccessControlEnabled() && !hasAccess(keyRelative, metadataFromS3)) {
                        throw accessDeniedException();
                    }

                    // need to remove the prefix "schema" in schema-defined attributes
                    Map<String, String> metadataFromS3WithPrefix = convertMetadataKeysToCamelCase(metadataFromS3);
                    metadataFromS3 = new HashMap<>();
                    for (String key : metadataFromS3WithPrefix.keySet()) {
                        // schema-defined attributes will have "schema" prefix
                        // need to remove the prefix before returning
                        if (key.startsWith("schema-")) {
                            String keyWithoutPrefix = key.split("schema-")[1];
                            metadataFromS3.put(keyWithoutPrefix, metadataFromS3WithPrefix.get(key));
                        } else {
                            metadataFromS3.put(key, metadataFromS3WithPrefix.get(key));
                        }
                    }

                    // validate jsonObject
                    String schemaId;
                    int schemaVersion;
                    try {
                        schemaId = getSchemaIdFromJsonObject(jsonObject);
                        schemaVersion = getSchemaVersionFromJsonObject(jsonObject);

                        // check schemaId
                        if (isEmpty(schemaId)) {
                            contextLogger.error("Invalid schemaId: Is empty");
                            throw new BadRequestException("Invalid schemaId: Is empty");
                        }
                        String schemaIdFromMetadata = metadataFromS3.get("schemaId");
                        if (!schemaId.equals(schemaIdFromMetadata)) {
                            contextLogger.error("Invalid schemaId: Must be same as the previous one");
                            throw new BadRequestException("Invalid schemaId: "
                                    + "Must be same as the previous one");
                        }

                        // schemaVersion cannot be lower than the previous version
                        int schemaVersionFromMetadata = Integer.parseInt(metadataFromS3.get("schemaVersion"));
                        if (schemaVersion < schemaVersionFromMetadata) {
                            contextLogger.error("Invalid schemaVersion: "
                                    + "Cannot update to a lower version of the schema");
                            throw new BadRequestException("Invalid schemaVersion: "
                                    + "Cannot update to a lower version of the schema");
                        }

                        Schema schema = schemaValidator.getSchema(schemaId, schemaVersion);
                        if (schema == null) {
                            throw (schemaNotFoundException(schemaId, schemaVersion));
                        }
                        schemaValidator.validateData(schema, JsonUtils.fromString(jsonObject.toString())).get();

                    } catch (Exception e) {
                        contextLogger.error(String.format("Schema validation failed for key:%s", keyRelative), e);
                        throw (e);
                    }

                    // extract metadata
                    Map<String, String> metadata = new HashMap<>();
                    jsonObject.getMap().keySet()
                            .forEach(key -> {
                                if (key.equals("data")) {
                                    // try to search for partnerId in "data" element
                                    String dataStr = jsonObject.getMap().get("data").toString();
                                    if (!(StringUtils.isEmpty(dataStr) && StringUtils.isBlank(dataStr))) {
                                        String partnerId =
                                                JsonObject.fromJson(dataStr).get().getString("partnerId");
                                        // if found, add it to metadata
                                        if (!(StringUtils.isEmpty(partnerId)
                                                && StringUtils.isBlank(partnerId))) {
                                            metadata.put("partnerId", partnerId);
                                        }
                                    }
                                } else {
                                    // add to metadata
                                    // prefix with "schema-" to differentiate from system-defined metadata
                                    metadata.put("schema-" + key, String.valueOf(jsonObject.getMap().get(key)));
                                }
                            });

                    // put ownerId
                    metadata.put("ownerId", ownerId);

                    // prepare metadata to store in s3
                    Map<String, String> metadataToS3 = convertMetadataKeysToSnakeCase(metadata);

                    // get bytes
                    byte[] bytes = jsonObject.getJsonObject("data") != null
                            ? jsonObject.getJsonObject("data").toBytes().get()
                            : new JsonObject().toBytes().get();

                    return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                            "application/octet-stream", metadataToS3, true);
                }).get());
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
        contextLogger.info("Invoked updateObjectAsBytes on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.UPDATE_OBJECT_AS_BYTES).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.UPDATE_OBJECT_AS_BYTES).get()
                .record(() -> Try.of(() -> {
                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }

                    // check if object exists
                    Map<String, String> metadataFromS3 = getObjectMetadataInternal(s3TypeEnum, keyRelative);
                    if (metadataFromS3 == null) {
                        throw keyRelativeNotFoundException(keyRelative);
                    }

                    // access control
                    metadataFromS3 = convertMetadataKeysToCamelCase(metadataFromS3);
                    // throw exception if access control is enabled and user does not have update access
                    if (isAccessControlEnabled() && !hasAccess(keyRelative, metadataFromS3)) {
                        throw accessDeniedException();
                    }

                    // create metadata and add ownerId
                    Map<String, String> metadata = new HashMap<>();
                    metadata.put("ownerId", ownerId);

                    // prepare metadata to store in s3
                    Map<String, String> metadataToS3 = convertMetadataKeysToSnakeCase(metadata);

                    return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                            "application/octet-stream", metadataToS3, true);
                }).get());
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<Boolean> deleteObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info("Invoked deleteObject on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.DELETE_OBJECT).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.DELETE_OBJECT).get()
                .record(() -> Try.of(() -> {
                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }

                    // check if object exists
                    Map<String, String> metadataFromS3 = getObjectMetadataInternal(s3TypeEnum, keyRelative);
                    if (metadataFromS3 == null) {
                        throw keyRelativeNotFoundException(keyRelative);
                    }

                    // access control
                    metadataFromS3 = convertMetadataKeysToCamelCase(metadataFromS3);
                    // throw exception if access control is enabled and user does not have delete access
                    if (isAccessControlEnabled() && !hasAccess(keyRelative, metadataFromS3)) {
                        throw accessDeniedException();
                    }

                    return deleteObjectInternal(s3TypeEnum, keyRelative);
                }).get());
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<List<String>> deleteObjects(S3TypeEnum s3TypeEnum, List<String> keyRelatives) {
        contextLogger.info("Invoked deleteObjects on S3Client, s3TypeEnum:{}, keyRelatives:{}",
                s3TypeEnum, keyRelatives);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.DELETE_OBJECTS).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.DELETE_OBJECTS).get()
                .record(() -> {
                    List<String> deletedKeys = new ArrayList<>();
                    return Try.of(() -> {
                        for (String keyRelative : keyRelatives) {
                            if (!isEmpty(keyRelative)) {

                                // check if object exists
                                Map<String, String> metadataFromS3 =
                                        getObjectMetadataInternal(s3TypeEnum, keyRelative);
                                if (metadataFromS3 != null) {

                                    // access control
                                    metadataFromS3 = convertMetadataKeysToCamelCase(metadataFromS3);
                                    // throw exception if access control is enabled and user does not have delete access
                                    if (isAccessControlEnabled() && !hasAccess(keyRelative, metadataFromS3)) {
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
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<ListS3ObjectsResponse> listObjects(S3TypeEnum s3TypeEnum, String keyRelative, S3Options s3Options) {
        contextLogger.info("Invoked listObjects on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.LIST_OBJECTS).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.LIST_OBJECTS).get()
                .record(() -> Try.of(() -> {
                    int maxKeysToList = s3Options.getMaxKeysToList();
                    if (maxKeysToList < 0 || maxKeysToList > 1000) {
                        maxKeysToList = 1000;
                    }

                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }

                    int finalMaxKeysToList = maxKeysToList;
                    return listObjectsInternal(
                            s3TypeEnum,
                            keyRelative,
                            finalMaxKeysToList,
                            null);
                }));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<ListS3ObjectsResponse> listNextBatchOfObjects(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            String continuationToken,
            S3Options s3Options) {
        contextLogger.info("Invoked listNextBatchOfObjects on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.LIST_NEXT_BATCH_OF_OBJECTS).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.LIST_NEXT_BATCH_OF_OBJECTS).get()
                .record(() -> Try.of(() -> {
                    int maxKeysToList = s3Options.getMaxKeysToList();
                    if (maxKeysToList < 0 || maxKeysToList > 1000) {
                        maxKeysToList = 1000;
                    }

                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        throw emptyKeyRelativeException();
                    }

                    int finalMaxKeysToList = maxKeysToList;
                    return listObjectsInternal(
                            s3TypeEnum,
                            keyRelative,
                            finalMaxKeysToList,
                            continuationToken);
                }));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<String> getPresignedUrl(S3TypeEnum s3TypeEnum, String keyRelative, int signatureDurationInMinutes) {
        contextLogger.info("Invoked getPresignedUrl on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.GET_PRE_SIGNED_URL).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.GET_PRE_SIGNED_URL).get()
                .record(() ->
                        Try.of(() -> super.getPresignedUrlInternal(s3TypeEnum, keyRelative, signatureDurationInMinutes))
                );
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<byte[]> getPresignedObjectBytes(String presignedUrl) {
        contextLogger.info("Invoked getPresignedObjectBytes on S3Client, presignedUrl:{}", presignedUrl);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.GET_PRE_SIGNED_OBJECT_AS_BYTES).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.GET_PRE_SIGNED_OBJECT_AS_BYTES).get()
                .record(() ->
                        Try.of(() -> {
                            HttpRequest request = HttpRequest.newBuilder()
                                    .uri(new URI(presignedUrl))
                                    .GET()
                                    .build();

                            HttpResponse<InputStream> httpResponse = HttpClient.newBuilder()
                                    .build()
                                    .send(request, HttpResponse.BodyHandlers.ofInputStream());

                            return IOUtils.toByteArray(httpResponse.body());
                        }).filter(byteResponse -> byteResponse != null && byteResponse.length > 0));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<CreateMultipartUploadResponse> createMultipartUpload(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info(
                "Invoked createMultipartUpload on S3Client, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.CREATE_MULTIPART_UPLOAD).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.CREATE_MULTIPART_UPLOAD).get()
                .record(() -> {
                    CreateMultipartUploadRequest createMultipartUploadRequest = CreateMultipartUploadRequest.builder()
                            .bucket(getBucketByType(s3TypeEnum))
                            .key(generateKey(s3TypeEnum, keyRelative))
                            .build();

                    return Try.of(() -> s3Client.createMultipartUpload(createMultipartUploadRequest));
                });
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
        contextLogger.info(
                "Invoked uploadPart on S3Client, s3TypeEnum:{}, keyRelative:{}, partNumber:{}, uploadId:{}",
                s3TypeEnum, keyRelative, partNumber, uploadId);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.UPLOAD_PART).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.UPLOAD_PART).get()
                .record(() -> {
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
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<CompleteMultipartUploadResponse> completeMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                        String keyRelative,
                                                                        Collection<CompletedPart> parts,
                                                                        String uploadId) {
        contextLogger.info(
                "Invoked completeMultipartUpload on S3Client, s3TypeEnum:{}, keyRelative:{}, uploadId:{}",
                s3TypeEnum, keyRelative, uploadId);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.COMPLETE_MULTIPART_UPLOAD).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.COMPLETE_MULTIPART_UPLOAD).get()
                .record(() -> {
                    CompletedMultipartUpload completedMultipartUpload =
                            CompletedMultipartUpload.builder().parts(parts).build();
                    CompleteMultipartUploadRequest completeMultipartUploadRequest =
                            CompleteMultipartUploadRequest.builder()
                                    .bucket(getBucketByType(s3TypeEnum))
                                    .key(generateKey(s3TypeEnum, keyRelative))
                                    .uploadId(uploadId)
                                    .multipartUpload(completedMultipartUpload)
                                    .build();

                    return Try.of(() -> s3Client.completeMultipartUpload(completeMultipartUploadRequest));
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<AbortMultipartUploadResponse> abortMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                  String keyRelative,
                                                                  String uploadId) {
        contextLogger.info(
                "Invoked abortMultipartUpload on S3Client, s3TypeEnum:{}, keyRelative:{}, uploadId:{}",
                s3TypeEnum, keyRelative, uploadId);
        metricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.ABORT_MULTIPART_UPLOAD).get()
                .increment();
        return metricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.ABORT_MULTIPART_UPLOAD).get()
                .record(() -> {
                    AbortMultipartUploadRequest abortMultipartUploadRequest =
                            AbortMultipartUploadRequest.builder()
                                    .bucket(getBucketByType(s3TypeEnum))
                                    .key(generateKey(s3TypeEnum, keyRelative))
                                    .uploadId(uploadId)
                                    .build();

                    return Try.of(() -> s3Client.abortMultipartUpload(abortMultipartUploadRequest));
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
     * @return {@code Try<PutObjectResponse>}
     */
    private Try<PutObjectResponse> putObjectInternal(
            S3TypeEnum s3TypeEnum, String keyRelative, byte[] bytes, String
            contentEncoding, Map<String, String> metadata, Boolean update) {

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
        if (doesObjectExist(bucket, fullKey)) {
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
}
