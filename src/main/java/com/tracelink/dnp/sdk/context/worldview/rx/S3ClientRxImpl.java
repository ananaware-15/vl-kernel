package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.ListS3ObjectsResponse;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.Schema;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.util.json.JsonUtils;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import software.amazon.awssdk.core.BytesWrapper;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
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
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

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
     * @param wvAccessControls The access control parameters
     * @param contextLogger    context logger {@link ContextLogger}
     */
    S3ClientRxImpl(
            Vertx vertx,
            EventHeaders headers,
            AwsClientConfiguration clientConfig,
            S3Client s3Client,
            S3AsyncClient s3AsyncClient,
            S3MetricRegistry s3MetricRegistry,
            SchemaValidator schemaValidator,
            PolicyClientRx policyClientRx,
            WvAccessControls wvAccessControls,
            ContextLogger contextLogger) {
        super(vertx, headers, s3Client, s3AsyncClient, clientConfig, contextLogger, schemaValidator,
              s3MetricRegistry, wvAccessControls);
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
                                  builder.getEventHeaders(),
                                  builder.getAwsClientConfiguration(),
                                  builder.getS3Client(),
                                  builder.getS3AsyncClient(),
                                  builder.getS3MetricRegistry(),
                                  builder.getSchemaValidator(),
                                  builder.getPolicyClientRx(),
                                  builder.getWvAccessControls(),
                                  builder.getContextLogger());
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<Boolean> doesObjectExist(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info("Invoked doesObjectExist on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                           s3TypeEnum, keyRelative);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.DOES_OBJECT_EXISTS).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.DOES_OBJECT_EXISTS).get()
                               .record(() -> doesObjectExist(getBucketByType(s3TypeEnum),
                                                             generateKey(s3TypeEnum, keyRelative)));
    }

    /**
     * internal implementation CREATE  (Should be used for internal calls)
     *
     * @param bucket      S3 bucket
     * @param fullKey     prefix + keyRelative
     * @param inputStream payload
     * @return {@code Maybe<PutObjectResponse>} Maybe.empty() means object doesn't exist
     */
    private Single<PutObjectResponse> putObject(
            String bucket, String fullKey, InputStream inputStream, String contentEncoding, Boolean update) {

        return doesObjectExist(bucket, fullKey)
                .flatMap(existed -> {
                    if (!existed || (existed && update)) {
                        return Try.of(inputStream::available)
                                  .map(Integer::toUnsignedLong)
                                  .map(contentLength -> {
                                      PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                                                                                                .bucket(bucket)
                                                                                                .key(fullKey)
                                                                                                .contentLength(
                                                                                                        contentLength)
                                                                                                .contentEncoding(
                                                                                                        contentEncoding);

                                    /*
                                        Handle special case for SSE
                                     */
                                      String bucketType = StringUtils.substringAfterLast(bucket, "-");
                                      if (bucketMap.get(bucketType).getServerSideEncryption()) {
                                          builderRequest
                                                  .serverSideEncryption(ServerSideEncryption.AES256);

                                      }
                                      PutObjectRequest request = builderRequest.build();
                                      RequestBody body = RequestBody.fromInputStream(inputStream, contentLength);

                                      return s3Client.putObject(request, body);

                                  }).toSingle();
                    } else {
                        return Single.error(new IllegalArgumentException(
                                "Object already existed. Please set the update flag to overwrite"));
                    }
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Deprecated
    public Single<PutObjectResponse> putObject(S3TypeEnum s3TypeEnum, String keyRelative, InputStream inputStream) {
        return putObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream,
                         "application/octet-stream", false);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Deprecated
    public Single<PutObjectResponse> putString(S3TypeEnum s3TypeEnum, String keyRelative, String input) {
        if (!isEmpty(input) && !isEmpty(keyRelative)) {
            InputStream inputStream = new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8));
            Long length = Integer.toUnsignedLong(input.getBytes(StandardCharsets.UTF_8).length);

            return putObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream,
                             "text/plain", false);
        }
        return Single.error(new IllegalArgumentException("input and keyRelative cannot be empty"));
    }

    /**
     * internal implementation GET/READ (Should be used for internal calls)
     *
     * @param bucket  S3 bucket
     * @param fullKey prefix + keyRelative
     * @return {@code Maybe<ResponseBytes<GetObjectResponse>} Maybe.empty() means object doesn't exist
     */
    private Maybe<ResponseBytes<GetObjectResponse>> getObject(String bucket, String fullKey) {
        Maybe<ResponseBytes<GetObjectResponse>> retVal = Maybe.empty();
        if (!isEmpty(fullKey)) {
            GetObjectRequest request = GetObjectRequest.builder()
                                                       .bucket(bucket)
                                                       .key(fullKey)
                                                       .build();

            retVal = Try.of(() -> s3Client.getObject(request, ResponseTransformer.toBytes())).toMaybe();
        }
        return retVal;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Deprecated
    public Maybe<ResponseBytes<GetObjectResponse>> getObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        return getObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Deprecated
    public Maybe<String> getString(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);

        return doesObjectExist(bucket, fullKey)
                .flatMapMaybe(existed -> {
                    if (existed) {
                        return Try.of(() -> getObject(bucket, fullKey)
                                .map(BytesWrapper::asInputStream)
                                .map(is -> IOUtils.toString(is, Charset.defaultCharset()))).get();
                    } else {
                        return Maybe.empty();
                    }
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Deprecated
    public Maybe<InputStream> getInputStream(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);

        return doesObjectExist(bucket, fullKey)
                .flatMapMaybe(existed -> {
                    if (existed) {
                        return Try.of(() -> getObject(bucket, fullKey)
                                .map(BytesWrapper::asInputStream)).get();
                    } else {
                        return Maybe.empty();
                    }
                });
    }

    /**
     * {@inheritDoc}
     */
    private Single<PutObjectResponse> updateObject(
            String bucket, String fullKey, InputStream inputStream, String contentEncoding) {

        return doesObjectExist(bucket, fullKey)
                .flatMap(existed -> {
                    if (existed) {
                        return putObject(bucket, fullKey, inputStream, contentEncoding, true);
                    } else {
                        return Single.error(createNotFoundException(bucket, fullKey));
                    }
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Deprecated
    public Single<PutObjectResponse> updateObject(
            S3TypeEnum s3TypeEnum, String keyRelative, InputStream inputStream) {
        return updateObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream,
                            "application/octet-stream");
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Deprecated
    public Single<PutObjectResponse> updateString(S3TypeEnum s3TypeEnum, String keyRelative, String input) {
        if (input != null) {
            InputStream inputStream = new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8));
            return updateObject(
                    getBucketByType(s3TypeEnum),
                    generateKey(s3TypeEnum, keyRelative), inputStream, "text/plain");
        }
        return Single.error(new IllegalArgumentException("input and keyRelative cannot be empty"));
    }

    /**
     * {@inheritDoc}
     *
     * @return Maybe {@link software.amazon.awssdk.services.s3.model.ListObjectsV2Response}
     */
    @Override
    @Deprecated
    public Maybe<ListObjectsV2Response> listObjects(S3TypeEnum s3TypeEnum, String keyRelative) {

        Maybe<ListObjectsV2Response> retVal = Maybe.empty();
        if (!isEmpty(keyRelative)) {
            ListObjectsV2Request request = ListObjectsV2Request.builder()
                                                               .bucket(getBucketByType(s3TypeEnum))
                                                               .prefix(generateKey(s3TypeEnum, keyRelative))
                                                               .delimiter(null)
                                                               .maxKeys(1000)
                                                               .build();

            retVal = Try.of(() -> s3Client.listObjectsV2(request)).toMaybe();
        }
        return retVal;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<ListS3ObjectsResponse> listObjects(S3TypeEnum s3TypeEnum, String keyRelative, S3Options s3Options) {
        contextLogger.info("Invoked listObjects on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                           s3TypeEnum, keyRelative);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.LIST_OBJECTS).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.LIST_OBJECTS).get()
                               .record(() -> {
                                   int maxKeysToList = s3Options.getMaxKeysToList();
                                   if (maxKeysToList < 0 || maxKeysToList > 1000) {
                                       maxKeysToList = 1000;
                                   }

                                   // handle empty relativeKey
                                   if (isEmpty(keyRelative)) {
                                       Maybe.error(emptyKeyRelativeException());
                                   }

                                   int finalMaxKeysToList = maxKeysToList;
                                   return listObjectsInternal(
                                           s3TypeEnum,
                                           keyRelative,
                                           finalMaxKeysToList,
                                           null).toMaybe();
                               });
    }


    /**
     * {@inheritDoc}
     */
    @Override
    @Deprecated
    public Maybe<ListObjectsV2Response> listNextBatchOfObjects(S3TypeEnum s3TypeEnum, String keyRelative,
                                                               String continuationToken) {

        Maybe<ListObjectsV2Response> retVal = Maybe.empty();
        if (continuationToken != null) {
            ListObjectsV2Request request = ListObjectsV2Request.builder()
                                                               .bucket(getBucketByType(s3TypeEnum))
                                                               .prefix(generateKey(s3TypeEnum, keyRelative))
                                                               .continuationToken(continuationToken)
                                                               .delimiter(null)
                                                               .maxKeys(1000)
                                                               .build();

            retVal = Try.of(() -> s3Client.listObjectsV2(request)).toMaybe();
        }

        return retVal;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<ListS3ObjectsResponse> listNextBatchOfObjects(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            String continuationToken,
            S3Options s3Options) {
        contextLogger.info("Invoked listNextBatchOfObjects on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                           s3TypeEnum, keyRelative);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.LIST_NEXT_BATCH_OF_OBJECTS).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.LIST_NEXT_BATCH_OF_OBJECTS).get()
                               .record(() -> {
                                   int maxKeysToList = s3Options.getMaxKeysToList();
                                   if (maxKeysToList < 0 || maxKeysToList > 1000) {
                                       maxKeysToList = 1000;
                                   }

                                   // handle empty relativeKey
                                   if (isEmpty(keyRelative)) {
                                       return Maybe.error(emptyKeyRelativeException());
                                   }

                                   int finalMaxKeysToList = maxKeysToList;
                                   return listObjectsInternal(
                                           s3TypeEnum,
                                           keyRelative,
                                           finalMaxKeysToList,
                                           continuationToken).toMaybe();
                               });
    }

    /**
     * public wrapper for DELETE
     *
     * @param s3TypeEnum  s3 compartment type
     * @param keyRelative user-specified key suffix
     * @return {@code Maybe<Boolean>} Maybe.empty() means object doesn't exist
     */
    @Override
    @Deprecated
    public Single<Boolean> delObject(S3TypeEnum s3TypeEnum, String keyRelative) {

        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        return doesObjectExist(bucket, fullKey)
                .flatMap(existed -> {
                    if (existed) {
                        DeleteObjectRequest request = DeleteObjectRequest.builder()
                                                                         .bucket(bucket)
                                                                         .key(fullKey)
                                                                         .build();
                        return Single.fromCallable(() -> s3Client.deleteObject(request))
                                     .map(resp -> true);
                    } else {
                        return Single.error(createNotFoundException(bucket, fullKey));
                    }
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Deprecated
    public Single<PutObjectResponse> putObjectBytes(S3TypeEnum s3TypeEnum, String keyRelative, byte[] bytes) {
        return Try.of(() -> s3AsyncClient.putObject(
                builder -> porBuilder(
                        getBucketByType(s3TypeEnum),
                        generateKey(s3TypeEnum, keyRelative),
                        builder),
                AsyncRequestBody.fromBytes(bytes)).get()).toSingle();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @Deprecated
    public Maybe<byte[]> getObjectBytes(S3TypeEnum s3TypeEnum, String keyRelative) {
        return Try.of(() -> s3AsyncClient.getObject(
                builder -> gorBuilder(
                        getBucketByType(s3TypeEnum),
                        generateKey(s3TypeEnum, keyRelative),
                        builder),
                AsyncResponseTransformer.toBytes()).get().asByteArray()).toMaybe();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<JsonObject> getModeledObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info("Invoked getObject on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                           s3TypeEnum, keyRelative);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.GET_OBJECT).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.GET_OBJECT).get()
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

                                   CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                                           s3AsyncClient.getObject(request, AsyncResponseTransformer.toBytes());

                                   return Maybe.fromFuture(completableFuture)
                                               .flatMap(getObjectResponse -> {
                                                   // access control
                                                   Map<String, String> metadata =
                                                           convertMetadataKeysToCamelCase(
                                                                   getObjectResponse.response().metadata());
                                                   // return empty if user does not have access
                                                   if (!hasAccess(keyRelative, metadata)) {
                                                       return Maybe.empty();
                                                   }

                                                   // construct and return the json object (with metadata and data)
                                                   JsonObject jsonObject =
                                                           constructJsonObjectInternal(metadata, getObjectResponse
                                                                   .asUtf8String());
                                                   return Maybe.just(jsonObject);
                                               });
                               })).get();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<byte[]> getUnmodeledObjectAsBytes(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info("Invoked getObjectAsBytes on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                           s3TypeEnum, keyRelative);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.GET_OBJECT_AS_BYTES).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.GET_OBJECT_AS_BYTES).get()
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

                                   CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                                           s3AsyncClient.getObject(request, AsyncResponseTransformer.toBytes());

                                   return Maybe.fromFuture(completableFuture)
                                               .flatMap(getObjectResponse -> {
                                                   // access control
                                                   Map<String, String> metadata =
                                                           convertMetadataKeysToCamelCase(
                                                                   getObjectResponse.response().metadata());
                                                   // return empty if user does not have access
                                                   if (!hasAccess(keyRelative, metadata)) {
                                                       return Maybe.empty();
                                                   }
                                                   return Maybe.just(getObjectResponse.asByteArray());
                                               });
                               }).getOrElseGet(Maybe::error));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<Map<String, String>> getMetadata(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info("Invoked getMetadata on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                           s3TypeEnum, keyRelative);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.GET_METADATA).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.GET_METADATA).get()
                               .record(() -> getObjectMetadata(getBucketByType(s3TypeEnum),
                                                               generateKey(s3TypeEnum, keyRelative))
                                       .toMaybe()
                                       .onErrorResumeNext(ex -> {
                                           contextLogger.error(
                                                   String.format("Error when getting metadata for key relative %s",
                                                                 keyRelative), ex);
                                           if (ex instanceof NoSuchKeyException) {
                                               return Maybe.empty();
                                           } else {
                                               return Maybe.error(ex);
                                           }
                                       })
                                       .flatMap(metadataFromS3 -> {
                                           // access control
                                           Map<String, String> metadataWithPrefix =
                                                   convertMetadataKeysToCamelCase(metadataFromS3);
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
                                       }));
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
        contextLogger.info("Invoked putObject on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                           s3TypeEnum, keyRelative);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.PUT_OBJECT).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.PUT_OBJECT).get()
                               .record(() -> {
                                   // handle empty relativeKey
                                   if (isEmpty(keyRelative)) {
                                       return Single.error(emptyKeyRelativeException());
                                   }

                                   // check if object already exists
                                   return doesObjectExist(getBucketByType(s3TypeEnum),
                                                          generateKey(s3TypeEnum, keyRelative))
                                           .flatMap(objectExists -> {
                                               if (objectExists) {
                                                   return Single.error(keyAlreadyExistsException(keyRelative));
                                               }

                                               // validate jsonObject
                                               String schemaId;
                                               int schemaVersion;
                                               try {
                                                   schemaId = getSchemaIdFromJsonObject(jsonObject);
                                                   schemaVersion = getSchemaVersionFromJsonObject(jsonObject);
                                                   Schema schema = schemaValidator.getSchema(schemaId, schemaVersion);
                                                   if (schema == null) {
                                                       return Single
                                                               .error(schemaNotFoundException(schemaId, schemaVersion));
                                                   }
                                                   schemaValidator.validateData(schema, JsonUtils
                                                           .fromString(jsonObject.toString()))
                                                                  .get();

                                               } catch (Exception e) {
                                                   contextLogger.error(
                                                           String.format("Schema validation failed for key:%s",
                                                                         keyRelative), e);
                                                   return Single.error(e);
                                               }

                                               // extract metadata
                                               Map<String, String> metadata = new HashMap<>();
                                               jsonObject.getMap().keySet()
                                                         .forEach(key -> {
                                                             if (key.equals("data")) {
                                                                 // try to search for partnerNodeId in "data" element
                                                                 String dataStr =
                                                                         jsonObject.getMap().get("data").toString();
                                                                 if (!(StringUtils.isEmpty(dataStr) &&
                                                                         StringUtils.isBlank(dataStr))) {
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
                                                                 // prefix with "schema-" to differentiate from
                                                                 // system-defined metadata
                                                                 metadata.put("schema-" + key,
                                                                              String.valueOf(
                                                                                      jsonObject.getMap().get(key)));
                                                             }
                                                         });

                                               // put ownerId
                                               metadata.put(OWNER_ID, ownerId);

                                               // prepare metadata to store in s3
                                               Map<String, String> metadataToS3 =
                                                       convertMetadataKeysToSnakeCase(metadata);

                                               // get bytes
                                               byte[] bytes = jsonObject.getJsonObject("data") != null
                                                       ? jsonObject.getJsonObject("data").toBytes().get()
                                                       : new JsonObject().toBytes().get();

                                               return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                                                        "application/octet-stream", metadataToS3,
                                                                        false);
                                           });
                               });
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
        contextLogger.info("Invoked putObjectAsBytes on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                           s3TypeEnum, keyRelative);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.PUT_OBJECT_AS_BYTES).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.PUT_OBJECT_AS_BYTES).get()
                               .record(() -> {
                                   // handle empty relativeKey
                                   if (isEmpty(keyRelative)) {
                                       return Single.error(emptyKeyRelativeException());
                                   }

                                   // check if object already exists
                                   return doesObjectExist(getBucketByType(s3TypeEnum),
                                                          generateKey(s3TypeEnum, keyRelative))
                                           .flatMap(objectExists -> {
                                               if (objectExists) {
                                                   return Single.error(keyAlreadyExistsException(keyRelative));
                                               }

                                               // prepare metadata to store in s3
                                               Map<String, String> metadata =
                                                       s3Options.getMetadataForUnmodeledObject() != null
                                                               ? s3Options.getMetadataForUnmodeledObject()
                                                               : new HashMap<>();
                                               // put ownerId
                                               metadata.put(OWNER_ID, ownerId);

                                               return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                                                        "application/octet-stream",
                                                                        convertMetadataKeysToSnakeCase(metadata),
                                                                        false);
                                           });

                               });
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
        contextLogger.info("Invoked updateObject on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                           s3TypeEnum, keyRelative);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.UPDATE_OBJECT).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.UPDATE_OBJECT).get()
                               .record(() -> {
                                   // handle empty relativeKey
                                   if (isEmpty(keyRelative)) {
                                       return Single.error(emptyKeyRelativeException());
                                   }

                                   // check if object exists
                                   return getObjectMetadata(getBucketByType(s3TypeEnum),
                                                            generateKey(s3TypeEnum, keyRelative))
                                           .flatMap(metadataFromS3 -> {
                                               if (metadataFromS3 == null) {
                                                   return Single.error(keyRelativeNotFoundException(keyRelative));
                                               }

                                               // access control
                                               metadataFromS3 = convertMetadataKeysToCamelCase(metadataFromS3);
                                               // throw exception if user does not have access
                                               if (!hasAccess(keyRelative, metadataFromS3)) {
                                                   return Single.error(accessDeniedException());
                                               }

                                               // need to remove the prefix "schema" in schema-defined attributes
                                               Map<String, String> metadataFromS3WithPrefix =
                                                       convertMetadataKeysToCamelCase(metadataFromS3);
                                               metadataFromS3 =
                                                       removeSchemaPrefixFromMetadata(metadataFromS3WithPrefix);

                                               // validate jsonObject
                                               String schemaId;
                                               int schemaVersion;
                                               try {
                                                   schemaId = getSchemaIdFromJsonObject(jsonObject);
                                                   schemaVersion = getSchemaVersionFromJsonObject(jsonObject);

                                                   // check if this is a valid schemaId and schemaVersion to update
                                                   isValidSchemaIdAndVersionForUpdate(schemaId, schemaVersion,
                                                                                      metadataFromS3);

                                                   Schema schema = schemaValidator.getSchema(schemaId, schemaVersion);
                                                   if (schema == null) {
                                                       return Single
                                                               .error(schemaNotFoundException(schemaId, schemaVersion));
                                                   }
                                                   schemaValidator.validateData(schema, JsonUtils
                                                           .fromString(jsonObject.toString()))
                                                                  .get();

                                               } catch (Exception e) {
                                                   contextLogger.error(
                                                           String.format("Schema validation failed for key:%s",
                                                                         keyRelative), e);
                                                   return Single.error(e);
                                               }

                                               // extract metadata
                                               Map<String, String> metadata = new HashMap<>();
                                               jsonObject.getMap().keySet()
                                                         .forEach(key -> {
                                                             if (key.equals("data")) {
                                                                 // try to search for partnerNodeId in "data" element
                                                                 String dataStr =
                                                                         jsonObject.getMap().get("data").toString();
                                                                 if (!(StringUtils.isEmpty(dataStr) &&
                                                                         StringUtils.isBlank(dataStr))) {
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
                                                                 // prefix with "schema-" to differentiate from
                                                                 // system-defined metadata
                                                                 metadata.put("schema-" + key,
                                                                              String.valueOf(
                                                                                      jsonObject.getMap().get(key)));
                                                             }
                                                         });

                                               // put ownerId
                                               metadata.put(OWNER_ID, ownerId);

                                               // prepare metadata to store in s3
                                               Map<String, String> metadataToS3 =
                                                       convertMetadataKeysToSnakeCase(metadata);

                                               // get bytes
                                               byte[] bytes = jsonObject.getJsonObject("data") != null
                                                       ? jsonObject.getJsonObject("data").toBytes().get()
                                                       : new JsonObject().toBytes().get();

                                               return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                                                        "application/octet-stream", metadataToS3, true);
                                           });
                               });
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
        contextLogger.info("Invoked updateObjectAsBytes on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                           s3TypeEnum, keyRelative);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.UPDATE_OBJECT_AS_BYTES).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.UPDATE_OBJECT_AS_BYTES).get()
                               .record(() -> Try.of(() -> {
                                   // handle empty relativeKey
                                   if (isEmpty(keyRelative)) {
                                       throw emptyKeyRelativeException();
                                   }

                                   // check if object exists
                                   return getObjectMetadata(getBucketByType(s3TypeEnum),
                                                            generateKey(s3TypeEnum, keyRelative))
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
                                               metadata.put(OWNER_ID, ownerId);

                                               // prepare metadata to store in s3
                                               Map<String, String> metadataToS3 =
                                                       convertMetadataKeysToSnakeCase(metadata);

                                               return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                                                        "application/octet-stream", metadataToS3, true);
                                           });
                               }).get());
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<Boolean> deleteObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info("Invoked deleteObject on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                           s3TypeEnum, keyRelative);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.DELETE_OBJECT).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.DELETE_OBJECT).get()
                               .record(() -> Try.of(() -> {
                                   // handle empty relativeKey
                                   if (isEmpty(keyRelative)) {
                                       throw emptyKeyRelativeException();
                                   }

                                   // check if object exists
                                   return getObjectMetadata(getBucketByType(s3TypeEnum),
                                                            generateKey(s3TypeEnum, keyRelative))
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
                               }).get());
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<List<String>> deleteObjects(S3TypeEnum s3TypeEnum, List<String> keyRelatives) {
        contextLogger.info("Invoked deleteObjects on S3ClientRx, s3TypeEnum:{}, keyRelatives:{}",
                           s3TypeEnum, keyRelatives);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.DELETE_OBJECTS).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.DELETE_OBJECTS).get()
                               .record(() -> {
                                   List<String> deletedKeys = new ArrayList<>();
                                   return Try.of(() -> {
                                       for (String keyRelative : keyRelatives) {
                                           if (!isEmpty(keyRelative)) {

                                               // check if object exists
                                               getObjectMetadata(
                                                       getBucketByType(s3TypeEnum),
                                                       generateKey(s3TypeEnum, keyRelative))
                                                       .doOnSuccess(metadataFromS3 -> {
                                                           if (metadataFromS3 != null) {

                                                               // access control
                                                               metadataFromS3 =
                                                                       convertMetadataKeysToCamelCase(metadataFromS3);
                                                               // throw exception if user does not have access
                                                               if (!hasAccess(keyRelative, metadataFromS3)) {
                                                                   contextLogger.error(
                                                                           String.format(
                                                                                   "User does not have access to " +
                                                                                           "delete a key "
                                                                                           +
                                                                                           "while deleting multiple " +
                                                                                           "objects "
                                                                                           + "(deleteObjects). Key:%s",
                                                                                   keyRelative));
                                                                   throw new AccessDeniedException("Access Denied! "
                                                                                                           +
                                                                                                           "Failed to" +
                                                                                                           " delete " +
                                                                                                           "key:" +
                                                                                                           keyRelative);
                                                               } else {
                                                                   // delete the object
                                                                   boolean deleteStatus =
                                                                           deleteObjectInternal(s3TypeEnum, keyRelative)
                                                                                   .blockingGet();
                                                                   if (deleteStatus) {
                                                                       deletedKeys.add(keyRelative);
                                                                   } else {
                                                                       contextLogger.error(
                                                                               String.format(
                                                                                       "Failed to delete a key in S3 " +
                                                                                               "while "
                                                                                               +
                                                                                               "deleting multiple " +
                                                                                               "objects "
                                                                                               +
                                                                                               "(deleteObjects). " +
                                                                                               "Key:%s",
                                                                                       keyRelative));
                                                                   }
                                                               }
                                                           } else {
                                                               contextLogger.error(String.format(
                                                                       "Key not found while deleting "
                                                                               +
                                                                               "multiple objects (deleteObjects). " +
                                                                               "Key:%s",
                                                                       keyRelative));
                                                           }
                                                       }).subscribeOn(Schedulers.io()).blockingGet();
                                           }
                                       }
                                       return deletedKeys;
                                   }).toSingle();
                               });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<String> getPresignedUrl(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            int signatureDurationInMinutes) {
        contextLogger.info("Invoked getPresignedUrl on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                           s3TypeEnum, keyRelative);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.GET_PRE_SIGNED_URL).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.GET_PRE_SIGNED_URL).get()
                               .record(() -> getPresignedUrlWithAuthzCheck(s3TypeEnum, keyRelative,
                                                                           signatureDurationInMinutes));
    }


    private Single<String> getPresignedUrlWithAuthzCheck(S3TypeEnum s3TypeEnum, String keyRelative,
                                                         int signatureDurationInMinutes) {
        return verifyPolicy(PRESIGN_URL_POLICYNAME)
                .filter(b -> b)
                .switchIfEmpty(Single.error(new ForbiddenException("caller is not authorized to run getPresignedUrl")))
                .flatMap(x -> super.getPresignedUrlInternal(s3TypeEnum, keyRelative,
                                                            signatureDurationInMinutes));
    }


    private Single<Boolean> verifyPolicy(String policyName) {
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
        contextLogger.info(
                String.format("Invoked getPresignedObjectBytes on S3ClientRx, presignedUrl:%s", presignedUrl));
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.GET_PRE_SIGNED_OBJECT_AS_BYTES).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.GET_PRE_SIGNED_OBJECT_AS_BYTES).get()
                               .record(() ->
                                               Single.fromCallable(() -> {
                                                   HttpRequest request = HttpRequest.newBuilder()
                                                                                    .uri(new URI(presignedUrl))
                                                                                    .GET()
                                                                                    .build();

                                                   CompletableFuture<HttpResponse<InputStream>> response =
                                                           HttpClient.newBuilder()
                                                                     .build()
                                                                     .sendAsync(request, HttpResponse.BodyHandlers
                                                                             .ofInputStream());

                                                   return IOUtils.toByteArray(response.get().body());
                                               }));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<CreateMultipartUploadResponse> createMultipartUpload(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info("Invoked createMultipartUpload on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                           s3TypeEnum, keyRelative);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.CREATE_MULTIPART_UPLOAD).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.CREATE_MULTIPART_UPLOAD).get()
                               .record(() -> {
                                   CompletableFuture<CreateMultipartUploadResponse> response =
                                           s3AsyncClient.createMultipartUpload(CreateMultipartUploadRequest.builder()
                                                                                                           .bucket(getBucketByType(
                                                                                                                   s3TypeEnum))
                                                                                                           .key(generateKey(
                                                                                                                   s3TypeEnum,
                                                                                                                   keyRelative))
                                                                                                           .build());

                                   return RxUtils.fromFuture(response);
                               });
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
        contextLogger.info(
                "Invoked uploadPart on S3ClientRx, s3TypeEnum:{}, keyRelative:{}, partNumber:{}, uploadId:{}",
                s3TypeEnum, keyRelative, partNumber, uploadId);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.UPLOAD_PART).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.UPLOAD_PART).get()
                               .record(() -> {
                                   CompletableFuture<CompletedPart> part =
                                           s3AsyncClient.uploadPart(UploadPartRequest.builder()
                                                                                     .bucket(getBucketByType(
                                                                                             s3TypeEnum))
                                                                                     .key(generateKey(s3TypeEnum,
                                                                                                      keyRelative))
                                                                                     .uploadId(uploadId)
                                                                                     .partNumber(partNumber)
                                                                                     .build(),
                                                                    AsyncRequestBody.fromByteBuffer(buffer))
                                                        .thenApply(response -> CompletedPart.builder()
                                                                                            .partNumber(partNumber)
                                                                                            .eTag(response.eTag())
                                                                                            .build());

                                   return RxUtils.fromFuture(part);
                               });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<CompleteMultipartUploadResponse> completeMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                           String keyRelative,
                                                                           Collection<CompletedPart> parts,
                                                                           String uploadId) {
        contextLogger.info(
                "Invoked completeMultipartUpload on S3ClientRx, s3TypeEnum:{}, keyRelative:{}, uploadId:{}",
                s3TypeEnum, keyRelative, uploadId);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.COMPLETE_MULTIPART_UPLOAD).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.COMPLETE_MULTIPART_UPLOAD).get()
                               .record(() -> {
                                   CompleteMultipartUploadRequest completeMultipartUploadRequest =
                                           CompleteMultipartUploadRequest.builder()
                                                                         .bucket(getBucketByType(s3TypeEnum))
                                                                         .key(generateKey(s3TypeEnum, keyRelative))
                                                                         .uploadId(uploadId)
                                                                         .multipartUpload(
                                                                                 CompletedMultipartUpload.builder()
                                                                                                         .parts(parts)
                                                                                                         .build())
                                                                         .build();

                                   CompletableFuture<CompleteMultipartUploadResponse> response =
                                           s3AsyncClient.completeMultipartUpload(completeMultipartUploadRequest);

                                   return RxUtils.fromFuture(response);
                               });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<AbortMultipartUploadResponse> abortMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                     String keyRelative,
                                                                     String uploadId) {
        contextLogger.info(
                "Invoked abortMultipartUpload on S3ClientRx, s3TypeEnum:{}, keyRelative:{}, uploadId:{}",
                s3TypeEnum, keyRelative, uploadId);
        s3MetricRegistry.getCounter(S3MetricRegistry.S3MetricsEnum.ABORT_MULTIPART_UPLOAD).get()
                        .increment();
        return s3MetricRegistry.getTimer(S3MetricRegistry.S3MetricsEnum.ABORT_MULTIPART_UPLOAD).get()
                               .record(() -> {
                                   AbortMultipartUploadRequest abortMultipartUploadRequest =
                                           AbortMultipartUploadRequest.builder()
                                                                      .bucket(getBucketByType(s3TypeEnum))
                                                                      .key(generateKey(s3TypeEnum, keyRelative))
                                                                      .uploadId(uploadId)
                                                                      .build();

                                   CompletableFuture<AbortMultipartUploadResponse> response =
                                           s3AsyncClient.abortMultipartUpload(abortMultipartUploadRequest);

                                   return RxUtils.fromFuture(response);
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
        return RxUtils.fromFuture(response);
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
        return doesObjectExist(bucket, fullKey)
                .flatMap(objectExists -> {
                    if (objectExists) {
                        DeleteObjectRequest request = DeleteObjectRequest.builder()
                                                                         .bucket(bucket)
                                                                         .key(fullKey)
                                                                         .build();

                        CompletableFuture<DeleteObjectResponse> completableFuture = s3AsyncClient.deleteObject(request);
                        return RxUtils.fromFuture(completableFuture)
                                      .map(deleteObjectResponse -> true);
                    } else {
                        return Single.error(keyRelativeNotFoundException(keyRelative));
                    }
                });
    }

}
