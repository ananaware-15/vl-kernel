package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToGetRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToPutRequest;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.datameshpipelinemanager.datameshfactv1.DatameshPipelineManagerDataMeshFactV1;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.exceptions.WvConfigException;
import com.tracelink.dnp.sdk.models.s3.DynamicS3;
import com.tracelink.dnp.sdk.models.s3.EphemeralS3;
import com.tracelink.dnp.sdk.models.s3.IS3Category;
import com.tracelink.dnp.sdk.models.s3.QuarantineS3;
import com.tracelink.dnp.sdk.models.s3.S3BucketConfiguration;
import com.tracelink.dnp.sdk.models.s3.S3Configuration;
import com.tracelink.dnp.sdk.models.s3.StaticS3;
import com.tracelink.dnp.sdk.models.s3.TransferS3;
import com.tracelink.dnp.sdk.utils.CaseUtils;
import com.tracelink.dnp.sdk.utils.ProcessChainUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.processor.chain.WriteRequestProcessorChain;
import com.tracelink.wv.utils.schema.Schema;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.security.AccessControlHelper;
import com.tracelink.wv.utils.util.json.JsonAttributes;
import com.tracelink.wv.utils.util.json.JsonUtils;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedGetObjectRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedPutObjectRequest;
import software.amazon.awssdk.services.s3.presigner.model.PutObjectPresignRequest;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import static java.util.Objects.isNull;
import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.isNotEmpty;
import static org.apache.commons.lang3.StringUtils.join;

/**
 * Class to hold common functionalities between rx and non-rx client
 */
public abstract class BaseS3Client {

    protected static final String OWNER_ID = "ownerId";
    protected static final String PARTNER_NODE_ID = "partnerNodeId";
    protected static final String SCHEMA_ID = "schemaId";
    protected static final String SCHEMA_VERSION = "objectTypeSchemaVersion";
    protected static final String OBJECT_TYPE = "objectType";

    protected Map<String, S3BucketConfiguration> bucketMap;
    protected Map<Class<? extends IS3Category>, List<String>> s3TypeToBucketMap;
    protected String defaultBucketName;

    protected final S3Presigner presigner;
    protected final String dataspace;
    protected final String application;
    protected final String ownerId;

    protected final ContextLogger contextLogger;
    protected final S3MetricRegistry s3MetricRegistry;
    protected final SchemaValidator schemaValidator;
    protected final S3Configuration s3Configuration;
    protected final S3Client s3Client;
    protected final S3AsyncClient s3AsyncClient;
    protected final Vertx vertx;
    protected final WvAccessControls wvAccessControls;
    protected final ModuleContext moduleContext;

    protected final MessageClient messageClient;
    protected final MessageClientRx messageClientRx;
    protected final WriteRequestProcessorChain writeRequestProcessorChain;

    boolean isLinkingOn;
    Set<String> linkingOffObjectTypes;
    boolean isAccessControlsDisabled;
    protected boolean isFactGenerationDisabled;
    TLAuthzTokenClient tokenClient;

    // type of buckets supported
    protected static final List<Class<? extends IS3Category>> S3_BUCKET_TYPE_CLASSES = Lists.newArrayList(
            DynamicS3.class,
            StaticS3.class,
            EphemeralS3.class,
            TransferS3.class,
            QuarantineS3.class);

    protected BaseS3Client(Vertx vertx,
                           DnpHeaderData dnpHeaderData,
                           S3Client s3Client,
                           S3AsyncClient s3AsyncClient,
                           AwsClientConfiguration clientConfig,
                           ContextLogger contextLogger,
                           SchemaValidator schemaValidator,
                           S3MetricRegistry s3MetricRegistry,
                           MessageClient messageClient,
                           MessageClientRx messageClientRx,
                           boolean isFactGenerationDisabled,
                           WvAccessControls wvAccessControls,
                           ModuleContext moduleContext) {
        this.vertx = vertx;
        this.ownerId = dnpHeaderData.getOwnerId();
        this.dataspace = dnpHeaderData.getDataSpace();
        this.application = dnpHeaderData.getAppName();
        this.contextLogger = contextLogger;
        this.s3Configuration = clientConfig.getS3Configuration();
        this.s3Client = s3Client;
        this.s3AsyncClient = s3AsyncClient;
        this.schemaValidator = schemaValidator;
        this.s3MetricRegistry = s3MetricRegistry;
        this.wvAccessControls = wvAccessControls;
        this.messageClient = messageClient;
        this.messageClientRx = messageClientRx;
        this.moduleContext = moduleContext;
        this.moduleContext.

        this.isLinkingOn = wvAccessControls.isLinkingOn();
        this.linkingOffObjectTypes = wvAccessControls.getLinkingOffObjectTypes();
        this.isAccessControlsDisabled = wvAccessControls.isAccessControlsDisabled();
        this.isFactGenerationDisabled = isFactGenerationDisabled;
        this.tokenClient = wvAccessControls.getTokenClient();

        this.writeRequestProcessorChain = new WriteRequestProcessorChain(contextLogger);

        this.presigner = S3Presigner.builder()
                .credentialsProvider(clientConfig.getCredentialsProvider())
                .region(clientConfig.getRegion())
                .build();

        Try.run(this::initialize)
                .onFailure(e -> contextLogger.error("Failed to initialize s3 instance", e))
                .orElseThrow(e -> new RuntimeException("Failed to initialize S3", e));
    }

    protected BaseS3Client(Vertx vertx, DnpHeaderData dnpHeaderData, S3Client s3Client, S3AsyncClient s3AsyncClient,
                           AwsClientConfiguration clientConfig, ContextLogger contextLogger,
                           SchemaValidator schemaValidator, S3MetricRegistry s3MetricRegistry,
                           MessageClient messageClient, boolean isFactGenerationDisabled,
                           WvAccessControls wvAccessControls) {
        this(vertx, dnpHeaderData, s3Client, s3AsyncClient, clientConfig, contextLogger, schemaValidator,
                s3MetricRegistry, messageClient, null, isFactGenerationDisabled, wvAccessControls);
    }

    protected BaseS3Client(Vertx vertx, DnpHeaderData dnpHeaderData, S3Client s3Client, S3AsyncClient s3AsyncClient,
                           AwsClientConfiguration clientConfig, ContextLogger contextLogger,
                           SchemaValidator schemaValidator, S3MetricRegistry s3MetricRegistry,
                           MessageClientRx messageClientRx, boolean isFactGenerationDisabled,
                           WvAccessControls wvAccessControls) {
        this(vertx, dnpHeaderData, s3Client, s3AsyncClient, clientConfig, contextLogger, schemaValidator,
                s3MetricRegistry, null, messageClientRx, isFactGenerationDisabled, wvAccessControls);
    }

    private void initialize() throws WvConfigException {

        if (isNull(s3Configuration)) {
            throw new NullPointerException("s3Configuration is null");
        }

        Try.run(() -> parseBuckets(s3Configuration))
                .orElseThrow(throwable -> new WvConfigException("Could not parse buckets for S3 client.", throwable));

        bucketMap.forEach((key, value) -> contextLogger.debug("Bucket: {} => {}", key, value));

        s3TypeToBucketMap.forEach((key, value) ->
                contextLogger.debug("Category: {} , Bucket: {}", key.getSimpleName(), join(value, ",")));

        String archiveBucket = bucketMap.values().stream()
                .filter(S3BucketConfiguration::getArchiveBucket)
                .map(S3BucketConfiguration::getBucketName)
                .findAny()
                .orElse(null);

        if (!isEmpty(archiveBucket)) {
            contextLogger.debug("Archiving is configured to use bucket " + archiveBucket);
        } else {
            contextLogger.debug("S3 archiving is not configured");
        }

        for (Class<? extends IS3Category> c : S3_BUCKET_TYPE_CLASSES) {
            if (!s3TypeToBucketMap.containsKey(c)) {
                throw new WvConfigException("S3CategoryToBucketMap must define a mapping for " + c);
            }
        }

        for (String bucketName : s3TypeToBucketMap.values().stream()
                .flatMap(List::stream)
                .collect(Collectors.toList())) {
            if (!bucketMap.containsKey(bucketName)) {
                throw new WvConfigException("Unknown bucket: " + bucketName);
            }
        }

        defaultBucketName = bucketMap.values().stream()
                .filter(S3BucketConfiguration::getDefaultBucket)
                .findAny()
                .map(S3BucketConfiguration::getBucket).orElse("");

        String archiveBucketName = bucketMap.values().stream()
                .filter(S3BucketConfiguration::getArchiveBucket)
                .findAny()
                .map(S3BucketConfiguration::getBucket)
                .orElse(null);

        List<String> bucketNameStrings = bucketMap.values().stream()
                .map(s3BucketConfiguration ->
                        s3BucketConfiguration.getBucketName() + ":" + s3BucketConfiguration.getBucket())
                .collect(Collectors.toList());

        contextLogger.info("Buckets: {}", bucketNameStrings);
        contextLogger.info("Archive Bucket: {}", StringUtils.defaultIfEmpty(archiveBucketName, "--"));
    }

    private void parseBuckets(S3Configuration s3Configuration) throws WvConfigException {
        int numberOfDefaultBuckets = (int) s3Configuration.getConfiguredBuckets().stream()
                .filter(S3BucketConfiguration::getDefaultBucket).count();

        if (numberOfDefaultBuckets == 0) {
            throw new WvConfigException("One default s3 bucket must be configured");
        } else if (numberOfDefaultBuckets > 1) {
            throw new WvConfigException("Only one default s3 bucket must be configured");
        }

        int numberOfArchiveBuckets = (int) s3Configuration.getConfiguredBuckets().stream()
                .filter(S3BucketConfiguration::getArchiveBucket).count();

        if (numberOfArchiveBuckets == 0) {
            throw new WvConfigException("One archive s3 bucket must be configured");
        } else if (numberOfArchiveBuckets > 1) {
            throw new WvConfigException("Only one archive s3 bucket must be configured");
        }

        if (s3Configuration.getConfiguredBuckets().stream()
                .map(S3BucketConfiguration::getBucket).anyMatch(StringUtils::isEmpty)) {
            throw new WvConfigException("Bucket cannot be null");
        }

        bucketMap = s3Configuration.getConfiguredBuckets().stream()
                .collect(Collectors.toMap(S3BucketConfiguration::getBucketName, Function.identity()));
        s3TypeToBucketMap = getBucketNamesForS3TypeMap();

        // Potentially local vars
        Boolean failOnClassNotMapped = s3Configuration.getFailOnClassNotMapped();
    }

    private Map<Class<? extends IS3Category>, List<String>> getBucketNamesForS3TypeMap() {
        if (!s3Configuration.getS3Category2BucketMap().isEmpty()) {
            return s3Configuration.getS3Category2BucketMap();
        } else {
            Map<Class<? extends IS3Category>, List<String>> mapping = Maps.newHashMap();

            s3Configuration.getS3Category2BucketMappings().forEach(m -> {

                Try<Class<? extends IS3Category>> clazzTry = Try.of(() -> S3_BUCKET_TYPE_CLASSES.stream()
                        .filter(is3Category -> (Objects.equals(Optional.ofNullable(is3Category)
                                .map(Class::getSimpleName)
                                .orElse(""), m.getS3Category())))
                        .findFirst().orElseThrow(() -> new WvConfigException("s3Type class not found "
                                + m.getS3Category())));

                clazzTry.onSuccess(clazz -> mapping.put(clazz, m.getBucketList()));
            });

            s3Configuration.setS3Category2BucketMap(mapping);
            return mapping;
        }
    }


    private Map<Class<? extends IS3Category>, List<String>> getS3TypeToBucketMap() {
        return s3TypeToBucketMap;
    }

    private Map<String, S3BucketConfiguration> getBucketMap() {
        return bucketMap;
    }

    private String getBucketOrDefault(String bucketName) {
        return isEmpty(bucketName) ? defaultBucketName : bucketName;
    }

    public String getDefaultBucketName() {
        return defaultBucketName;
    }

    /**
     * Get the bucket for the given type.
     *
     * @param bucketType - Bucket type
     * @return Bucket name on success; empty string otherwise
     */
    public String getBucketByType(Class<? extends IS3Category> bucketType) {
        return this.getS3TypeToBucketMap()
                .getOrDefault(bucketType, Lists.newArrayList())
                .stream()
                .map(bucketName -> getBucketMap().getOrDefault(bucketName, null))
                .filter(Objects::nonNull)
                .map(S3BucketConfiguration::getBucket)
                .findFirst()
                .orElse("");
    }

    /**
     * Overloaded method that wraps its "sibling", by converting the Enum to the BucketType classes.
     *
     * @param s3TypeEnum :
     * @return bucket name
     */
    public String getBucketByType(S3TypeEnum s3TypeEnum) {
        switch (s3TypeEnum) {
            case EPHEMERAL:
                return getBucketByType(EphemeralS3.class);
            case STATIC:
                return getBucketByType(StaticS3.class);
            case TRANSFER:
                return getBucketByType(TransferS3.class);
            case QUARANTINE:
                return getBucketByType(QuarantineS3.class);
            case DYNAMIC:
            default:
                // For now we'll return the Dynamic type for default.
                return getBucketByType(DynamicS3.class);
        }
    }


    /**
     * Internal method for head object
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return Maybe of HeadObjectResponse
     */
    protected Maybe<HeadObjectResponse> headObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        // build the head object request
        HeadObjectRequest headObjectRequest = HeadObjectRequest.builder()
                .bucket(getBucketByType(s3TypeEnum))
                .key(generateKey(s3TypeEnum, keyRelative))
                .build();

        // using a sync client as async client takes longer to respond and eventually times out
        // since it is a blocking call, executing it with a different thread
        return vertx.rxExecuteBlocking(promise ->
                Try.of(() -> s3Client.headObject(headObjectRequest))
                        .onSuccess((Consumer<HeadObjectResponse>) promise::complete)
                        .onFailure(promise::fail))
                .map(o -> (HeadObjectResponse) o);
    }

    /**
     * Internal method for getting the object as input stream
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return Maybe of ResponseInputStream GetObjectResponse
     */
    protected Maybe<ResponseInputStream<GetObjectResponse>> getObjectAsInputStreamInternal(
            S3TypeEnum s3TypeEnum, String keyRelative) {
        // build the get object request
        GetObjectRequest getObjectRequest = GetObjectRequest.builder()
                .bucket(getBucketByType(s3TypeEnum))
                .key(generateKey(s3TypeEnum, keyRelative))
                .build();

        // using a sync client to get the input stream of the object (stream not available in async client)
        // since it is a blocking call, executing it with a different thread
        return vertx.rxExecuteBlocking(promise ->
                Try.of(() -> s3Client.getObject(getObjectRequest))
                        .onSuccess((Consumer<ResponseInputStream<GetObjectResponse>>) promise::complete)
                        .onFailure(promise::fail))
                .map(o -> (ResponseInputStream<GetObjectResponse>) o);
    }

    /**
     * Internal method for putting the object as input stream
     *
     * @param s3TypeEnum    s3TypeEnum
     * @param keyRelative   keyRelative
     * @param inputStream   inputStream of the object
     * @param contentLength contentLength of the object
     * @param metadata      metadata to be added to the object (the input stream passed can already have some metadata)
     *                      This will overwrite or add to the existing metadata (Pass null if no changes are needed)
     * @return Maybe of PutObjectResponse
     */
    protected Maybe<PutObjectResponse> putObjectAsInputStreamInternal(S3TypeEnum s3TypeEnum, String keyRelative,
                                                                      InputStream inputStream, long contentLength,
                                                                      Map<String, String> metadata) {
        // build the put object request
        PutObjectRequest.Builder putObjectRequestBuilder = PutObjectRequest.builder()
                .bucket(getBucketByType(s3TypeEnum))
                .key(generateKey(s3TypeEnum, keyRelative));

        // if metadata is provided, add to request
        if (metadata != null && metadata.size() > 0) {
            putObjectRequestBuilder.metadata(convertMetadataKeysToSnakeCase(metadata));
        }

        // using a sync client to get the input stream of the object (stream not available in async client)
        // since it is a blocking call, executing it with a different thread
        return vertx.rxExecuteBlocking(promise ->
                Try.of(() -> s3Client.putObject(putObjectRequestBuilder.build(),
                        RequestBody.fromInputStream(inputStream, contentLength)))
                        .onSuccess(putObjectResponse -> {
                            Try.run(() -> {
                                inputStream.close();
                            }).andFinally(() -> {
                                promise.complete(putObjectResponse);
                            }).get();
                        })
                        .onFailure(promise::fail))
                .map(o -> (PutObjectResponse) o);
    }

    /**
     * Internal method to genarate a presigned url to get an object
     *
     * @param request S3PresignedToGetRequest
     * @return presigned url
     */
    protected Single<String> presignedUrlToGetInternal(S3PresignedToGetRequest request) {
        S3TypeEnum s3TypeEnum = request.getS3Type();
        String keyRelative = request.getKeyRelative();
        int signatureValidityInMins = request.getSignatureValidityInMins();
        String customFilenameForDownload = request.getCustomFilenameForDownload();

        final String bucket = this.getBucketByType(s3TypeEnum);
        final String fullKey = this.generateKey(s3TypeEnum, keyRelative);

        return doesObjectExistInternal(bucket, fullKey)
                .flatMap(existed -> {
                    if (existed) {
                        return Single.fromCallable(() -> {
                            GetObjectRequest.Builder getObjectRequestBuilder =
                                    GetObjectRequest.builder()
                                            .bucket(bucket)
                                            .key(fullKey);

                            // if a custom filename is set in the S3Options, add it to the request builder
                            if (!isNull(customFilenameForDownload) && !isEmpty(customFilenameForDownload)) {
                                getObjectRequestBuilder.responseContentDisposition("attachment; filename="
                                        + customFilenameForDownload);
                            }

                            // Create a GetObjectPresignRequest to specify the signature duration
                            GetObjectPresignRequest getObjectPresignRequest =
                                    GetObjectPresignRequest.builder()
                                            .signatureDuration(Duration.ofMinutes(signatureValidityInMins))
                                            .getObjectRequest(getObjectRequestBuilder.build())
                                            .build();

                            PresignedGetObjectRequest presignedRequest =
                                    presigner.presignGetObject(getObjectPresignRequest);

                            return presignedRequest.url().toURI().toString();
                        });
                    } else {
                        return Single.error(new NotFoundException(
                                String.format("Cannot generate a presigned URL to get the object since the bucket %s, "
                                        + "key %s does not exist", bucket, fullKey)));
                    }
                });
    }

    /**
     * Internal method to genarate a presigned url to put an object
     *
     * @param request S3PresignedToPutRequest
     * @return presigned url
     */
    protected Single<String> presignedUrlToPutInternal(S3PresignedToPutRequest request) {
        S3TypeEnum s3TypeEnum = request.getS3Type();
        String keyRelative = request.getKeyRelative();
        int signatureDurationInMinutes = request.getSignatureValidityInMins();

        final String bucket = this.getBucketByType(s3TypeEnum);
        final String fullKey = this.generateKey(s3TypeEnum, keyRelative);

        return doesObjectExistInternal(bucket, fullKey)
                .flatMap(exists -> {
                    if (!exists) {
                        return Single.fromCallable(() -> {
                            PutObjectRequest.Builder putObjectRequestBuilder =
                                    PutObjectRequest.builder()
                                            .bucket(bucket)
                                            .key(fullKey);

                            // Create a PutObjectPresignRequest to specify the signature duration
                            PutObjectPresignRequest putObjectPresignRequest =
                                    PutObjectPresignRequest.builder()
                                            .signatureDuration(Duration.ofMinutes(signatureDurationInMinutes))
                                            .putObjectRequest(putObjectRequestBuilder.build())
                                            .build();

                            PresignedPutObjectRequest presignedRequest =
                                    presigner.presignPutObject(putObjectPresignRequest);

                            return presignedRequest.url().toURI().toString();
                        });
                    } else {
                        return Single.error(new NotFoundException(
                                String.format("Cannot generate a presigned URL to put the object since the bucket %s, "
                                        + "key %s already exists", bucket, fullKey)));
                    }
                });
    }

    /**
     * An internal implementation to copy an object from source to destination
     *
     * @param sourceS3Type           sourceS3Type
     * @param sourceKeyRelative      sourceKeyRelative
     * @param destinationS3Type      destinationS3Type
     * @param destinationKeyRelative destinationKeyRelative
     * @return PutObjectResponse
     */
    protected Single<PutObjectResponse> copyObjectInternal(
            S3TypeEnum sourceS3Type, String sourceKeyRelative,
            S3TypeEnum destinationS3Type, String destinationKeyRelative) {

        // copy the source object to destination
        // 1. get the source object's content length
        // 2. get the source object as input stream
        // 3. "put" to the destination
        return headObjectInternal(sourceS3Type, sourceKeyRelative)
                .flatMap(headObjectResponse -> {
                    return getObjectAsInputStreamInternal(sourceS3Type, sourceKeyRelative)
                            .map(objectResponseResponseInputStream -> {
                                return Pair.of(objectResponseResponseInputStream, headObjectResponse);
                            });
                })
                .flatMap(pair -> {
                    ResponseInputStream<GetObjectResponse> sourceObjectInputStream = pair.getLeft();
                    Map<String, String> metadata = removeSchemaPrefixFromMetadata(pair.getRight().metadata());
                    long sourceObjectContentLength = pair.getRight().contentLength();
                    return putObjectAsInputStreamInternal(destinationS3Type, destinationKeyRelative,
                            sourceObjectInputStream, sourceObjectContentLength,
                            convertMetadataKeysToSnakeCase(metadata))
                            .map(putObjectResponse -> putObjectResponse);
                }).toSingle();
    }


    /**
     * An internal implementation to copy a source pre-signed object to destination
     *
     * @param sourcePresignedUrl     sourcePresignedUrl
     * @param destinationS3Type      destinationS3Type
     * @param destinationKeyRelative destinationKeyRelative
     * @return PutObjectResponse
     */
    protected Single<PutObjectResponse> copyPresignedUrlObjectInternal(
            String sourcePresignedUrl,
            S3TypeEnum destinationS3Type,
            String destinationKeyRelative) {

        return Single.fromCallable(() -> {
            HttpRequest request = HttpRequest.newBuilder().uri(new URI(sourcePresignedUrl)).GET().build();
            CompletableFuture<HttpResponse<InputStream>> response = HttpClient.newBuilder().build()
                    .sendAsync(request, HttpResponse.BodyHandlers.ofInputStream());
            return response.get();
        }).flatMap(httpResponse -> {
            int statusCode = httpResponse.statusCode();
            if (statusCode != 200) {
                String body = IOUtils.toString(httpResponse.body(), StandardCharsets.UTF_8);
                String message =
                        String.format("Got back status %s when attempted to read the pre-signed url object."
                                + " Message - %s", statusCode, body);
                return Single.error(new BadRequestException(message));
            }

            // get the content length from the response header
            Optional<String> contentLengthInStr = httpResponse.headers().firstValue("Content-Length");
            long contentLength = Long.parseLong(contentLengthInStr.orElse("0"));

            // set the ownerId in the metadata
            Map<String, String> metadata = new HashMap<>();
            metadata.put(OWNER_ID, ownerId);

            return putObjectAsInputStreamInternal(destinationS3Type, destinationKeyRelative,
                    httpResponse.body(), contentLength, convertMetadataKeysToSnakeCase(metadata)).toSingle();
        });
    }

    /**
     * Generates Full S3 Path/Key
     *
     * @param s3TypeEnum  Bucket Compartment Type
     * @param keyRelative Suffix
     * @return String representation of S3 key path
     */
    protected String generateKey(S3TypeEnum s3TypeEnum, String keyRelative) {
        String delimiter = "/";
        return String.join(delimiter,
                s3TypeEnum.toString().toLowerCase(),
                dataspace,
                application,
                keyRelative
        );
    }

    protected Single<String> getPresignedUrlInternal(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            int signatureDurationInMinutes,
            S3Options s3Options) {
        final String bucket = this.getBucketByType(s3TypeEnum);
        final String fullKey = this.generateKey(s3TypeEnum, keyRelative);

        return doesObjectExistInternal(bucket, fullKey)
                .flatMap(existed -> {
                    if (existed) {
                        return Single.fromCallable(() -> {
                            GetObjectRequest.Builder getObjectRequestBuilder =
                                    GetObjectRequest.builder()
                                            .bucket(bucket)
                                            .key(fullKey);

                            // if a custom filename is set in the S3Options, add it to the request builder
                            if (!isNull(s3Options) && !isEmpty(s3Options.getCustomFilenameForDownload())) {
                                getObjectRequestBuilder.responseContentDisposition("attachment; filename="
                                        + s3Options.getCustomFilenameForDownload());
                            }

                            // Create a GetObjectPresignRequest to specify the signature duration
                            GetObjectPresignRequest getObjectPresignRequest =
                                    GetObjectPresignRequest.builder()
                                            .signatureDuration(Duration.ofMinutes(signatureDurationInMinutes))
                                            .getObjectRequest(getObjectRequestBuilder.build())
                                            .build();

                            PresignedGetObjectRequest presignedRequest =
                                    presigner.presignGetObject(getObjectPresignRequest);

                            return presignedRequest.url().toURI().toString();
                        });
                    } else {
                        return Single.error(keyRelativeNotFoundException(keyRelative));
                    }
                });
    }

    /*
     * *
     * Internal implementation to check if object exists.
     *
     * NOTE: this should be used for all internal calls, so we aren't double dipping to get bucket or build key
     *
     * @param bucket S3 bucketName
     * @param fullKey prefix + keyRelative
     * @return Boolean
     */
    protected Single<Boolean> doesObjectExistInternal(String bucket, String fullKey) {
        if (!isEmpty(fullKey)) {
            GetObjectRequest request = GetObjectRequest.builder()
                    .bucket(bucket)
                    .key(fullKey)
                    .range("bytes=-1")
                    .build();

            return ScheduledRxUtils.singleFromFuture(moduleContext,
                    s3AsyncClient.getObject(request, AsyncResponseTransformer.toBytes()))
                    .flatMap(response -> Single.just(true))
                    .onErrorResumeNext(ex -> {
                        if (ex instanceof NoSuchKeyException || ex.getMessage().contains("NoSuchKeyException")) {
                            return Single.just(false);
                        } else {
                            return Single.error(ex);
                        }
                    });
        } else {
            return Single.error(emptyKeyRelativeException());
        }
    }

    protected Single<Boolean> doesObjectExistInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        return doesObjectExistInternal(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative));
    }

    protected Boolean doesObjectExistBlocking(String bucket, String fullKey) {
        return doesObjectExistInternal(bucket, fullKey).blockingGet();
    }

    protected Single<Map<String, String>> getObjectMetadata(String bucket, String fullKey) {
        if (!isEmpty(fullKey)) {
            GetObjectRequest request = GetObjectRequest.builder()
                    .bucket(bucket)
                    .key(fullKey)
                    .range("bytes=-1")
                    .build();

            return ScheduledRxUtils.singleFromFuture(moduleContext,
                    s3AsyncClient.getObject(request, AsyncResponseTransformer.toBytes()))
                    .map(response -> response.response().metadata())
                    .map(this::convertMetadataKeysToCamelCase)
                    .map(this::removeSchemaPrefixFromMetadata)
                    .onErrorResumeNext(e -> {
                        contextLogger.debug("Failed to get metadata", e);
                        return Single.error(e);
                    });
        } else {
            return Single.error(new IllegalArgumentException("keyRelative cannot be empty"));
        }
    }

    protected Single<Map<String, String>> getObjectMetadata(S3TypeEnum s3TypeEnum, String keyRelative) {
        return getObjectMetadata(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative));
    }

    protected Map<String, String> getObjectMetadataBlocking(String bucket, String fullKey) {
        return getObjectMetadata(bucket, fullKey).blockingGet();
    }

    protected Single<List<Pair<String, Map<String, String>>>> getObjectsMetadata(
            S3TypeEnum s3TypeEnum,
            List<String> keyRelatives) {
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
                            .map(metadata -> Pair.of(keyRelative, metadata))
                            .toObservable();
                }).toList();
    }

    protected void gorBuilder(String bucketName, String key, GetObjectRequest.Builder gor) {
        gor.key(key).bucket(bucketName);
    }

    protected void porBuilder(String bucketName, String key, PutObjectRequest.Builder por) {
        por.key(key).bucket(bucketName);
    }

    /**
     * internal implementation of getTags
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return GetObjectTaggingResponse Maybe representing object's tags
     */
    protected Maybe<GetObjectTaggingResponse> getTagsInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        return getObjectMetadata(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative))
                .toMaybe()
                .flatMap(metadataFromS3 -> {
                    // access control
                    Map<String, String> metadataWithPrefix = convertMetadataKeysToCamelCase(metadataFromS3);
                    Map<String, String> metadata = removeSchemaPrefixFromMetadata(metadataWithPrefix);

                    // return empty if user does not have access
                    if (!hasAccess(keyRelative, metadata)) {
                        return Maybe.empty();
                    }

                    GetObjectTaggingRequest request = GetObjectTaggingRequest.builder()
                            .bucket(getBucketByType(s3TypeEnum))
                            .key(generateKey(s3TypeEnum, keyRelative))
                            .build();

                    return ScheduledRxUtils.singleFromFuture(moduleContext, s3AsyncClient.getObjectTagging(request))
                            .toMaybe();
                });
    }

    /**
     * internal implementation to get object as bytes
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return GetObjectResponse
     */
    protected Single<ResponseBytes<GetObjectResponse>> getObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        GetObjectRequest request = GetObjectRequest.builder()
                .bucket(bucket)
                .key(fullKey)
                .build();

        CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                s3AsyncClient.getObject(request, AsyncResponseTransformer.toBytes());

        return Single.fromFuture(completableFuture);
    }

    /**
     * internal implementation of listObjects (should be used for internal calls)
     *
     * @param s3TypeEnum        s3TypeEnum
     * @param keyRelative       keyRelative
     * @param maxKeys           maxKeys
     * @param continuationToken continuationToken (null for listObjects)
     * @return {@code ListObjectsV2Response}
     */
    protected Single<ListObjectsV2Response> listObjectsInternal(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            int maxKeys,
            String continuationToken) {

        ListObjectsV2Request.Builder requestBuilder = ListObjectsV2Request.builder()
                .bucket(getBucketByType(s3TypeEnum))
                .prefix(generateKey(s3TypeEnum, keyRelative))
                .delimiter(null)
                .maxKeys(maxKeys);

        // handling listNextBatchOfObjects case
        if (continuationToken != null) {
            requestBuilder.continuationToken(continuationToken);
        }

        // response from s3
        CompletableFuture<ListObjectsV2Response> responseFromS3Future =
                s3AsyncClient.listObjectsV2(requestBuilder.build());
        Single<ListObjectsV2Response> responseFromS3 =
                ScheduledRxUtils.singleFromFuture(moduleContext, responseFromS3Future);

        return responseFromS3.flatMap(resp -> responseFromS3.map(ListObjectsV2Response::contents)
                .flattenAsObservable(items -> items)
                .flatMapSingle(s3Object -> hasAccessToS3Object(s3TypeEnum, s3Object)
                        .map(hasAccess -> Pair.of(s3Object, hasAccess)))
                .filter(Pair::getRight)
                .map(Pair::getLeft)
                .toList()
                .map(filteredS3Objects -> {
                    return ListObjectsV2Response.builder()
                            .commonPrefixes(resp.commonPrefixes())
                            .contents(filteredS3Objects)            // adding only filtered objects
                            .continuationToken(resp.continuationToken())
                            .delimiter(resp.delimiter())
                            .encodingType(resp.encodingType())
                            .isTruncated(resp.isTruncated())
                            .keyCount(filteredS3Objects.size())     // adding only filtered objects size
                            .maxKeys(resp.maxKeys())
                            .name(resp.name())
                            .nextContinuationToken(resp.nextContinuationToken())
                            .prefix(resp.prefix())
                            .startAfter(resp.startAfter())
                            .build();
                }));

    }

    /**
     * Get schemaId from jsonObject
     *
     * @param jsonObject jsonObject
     * @return schemaId
     * @throws BadRequestException if schemaId is not found
     */
    protected String getSchemaIdFromJsonObject(JsonObject jsonObject) throws BadRequestException {
        // check if null
        if (jsonObject == null || !jsonObject.containsKey(SCHEMA_ID)) {
            throw new BadRequestException("jsonObject or schemaId in jsonObject is null");
        }

        // check if schemaId and is blank
        String schemaId = jsonObject.getString(SCHEMA_ID);
        if (!StringUtils.isBlank(schemaId)) {
            return schemaId;
        } else {
            throw new BadRequestException("schemaId is blank");
        }
    }

    /**
     * Get schemaVersion in jsonObject
     *
     * @param jsonObject jsonObject
     * @return schemaVersion
     * @throws BadRequestException if schemaVersion is not found
     */
    protected int getSchemaVersionFromJsonObject(JsonObject jsonObject) throws BadRequestException {
        // check if null
        if (jsonObject == null || !jsonObject.containsKey(SCHEMA_VERSION)) {
            throw new BadRequestException("jsonObject or objectTypeSchemaVersion in jsonObject is null");
        }

        // check if schemaVersion and is blank
        Integer schemaVersion = MapUtils.getInteger(jsonObject.getMap(), SCHEMA_VERSION);
        if (schemaVersion == null) {
            throw new BadRequestException("objectTypeSchemaVersion is blank");
        }
        return schemaVersion;
    }

    /**
     * Check if user has access to read, update and delete
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return true if has access, else false
     */
    protected Single<Boolean> hasAccess(S3TypeEnum s3TypeEnum, String keyRelative) {
        // get the metadata
        return getObjectMetadata(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative))
                .map(metadata -> hasAccess(keyRelative, metadata))
                .onErrorResumeNext(e -> {
                    contextLogger.debug("Failed to verify if the user has access on object: {}", keyRelative, e);
                    return Single.just(false);
                });
    }

    /**
     * Check if user has access to read, update and delete
     *
     * @param keyRelative keyRelative
     * @param metadata    S3 metadata
     * @return true if has access, else false
     */
    protected boolean hasAccess(String keyRelative, Map<String, String> metadata) throws Exception {
        if (isAccessControlsDisabled) {
            return true;
        }

        // metadata should not be null
        if (isNull(metadata)) {
            return false;
        }
        metadata = removeSchemaPrefixFromMetadata(metadata);

        final String dataOwnerId = metadata.getOrDefault(OWNER_ID, null);
        final String dataPartnerNodeId = metadata.getOrDefault(PARTNER_NODE_ID, null);
        final String dataSchemaId = metadata.getOrDefault(SCHEMA_ID, null);
        final Integer dataObjectTypeSchemaVersion = Optional.ofNullable(metadata.get(SCHEMA_VERSION))
                .map(Integer::parseInt)
                .orElse(null);

        // TODO: Remove this logic once data have been migrated to contain ownerId
        if (isEmpty(dataOwnerId)) {
            return true;
        }
        // keyRelative, ownerId should not be empty
        if (isEmpty(keyRelative) || isEmpty(ownerId)) {
            return false;
        }
        if (dataSchemaId == null) { // handle unmodeled object
            return ownerId.equals(dataOwnerId);
        }

        Schema schema = schemaValidator.getSchema(dataSchemaId, dataObjectTypeSchemaVersion);

        boolean isLinkingEnabled = !isEmpty(dataSchemaId)
                && isLinkingEnabled(dataSchemaId, isLinkingOn, linkingOffObjectTypes);

        boolean result;

        if (isLinkingEnabled) {

            if (tokenClient != null) {
                result = hasApplicationAccess(schema,
                        tokenClient.getMembershipNetworkNodeId(ownerId, application),
                        dataPartnerNodeId,
                        ownerId,
                        dataOwnerId);
            } else {
                result = false;
            }

            contextLogger.debug("Checking if the user has application access on key:{}, result:{}",
                    keyRelative, result);

        } else {
            result = ownerId.equals(dataOwnerId);
        }

        return result;
    }

    /**
     * Check if user has application access to this record
     *
     * @param schema                  schema
     * @param appMembershipNetworkIds network node ids for the this user application memberships
     * @param dataPartnerNodeId       partner node id from data
     * @param requestOwnerId          ownerId from request
     * @param dataOwnerId             ownerId from data
     * @return true if has access, else false
     */
    protected boolean hasApplicationAccess(Schema schema,
                                                Set<String> appMembershipNetworkIds,
                                                String dataPartnerNodeId,
                                                String requestOwnerId,
                                                String dataOwnerId) {

        if (CollectionUtils.isEmpty(appMembershipNetworkIds)) {
            return false;
        }

        if (isNotEmpty(requestOwnerId)) {
            if (AccessControlHelper.isAppOwner(requestOwnerId, appMembershipNetworkIds)) {
                return requestOwnerId.equals(dataOwnerId);
            } else {
                // Check if partnerNodeId exists in the schema. If it doesn't exist we return false
                // This is not supposed to happen when linking is on, otherwise it's a modeling error.
                if (schema.getDataNode().findValue(PARTNER_NODE_ID) == null) {
                    return false;
                }
                return requestOwnerId.equals(dataOwnerId) && appMembershipNetworkIds.contains(dataPartnerNodeId);
            }
        }
        return false;
    }

    /**
     * Convert metadata keys from snake_case to camelCase
     *
     * @param metadata metadata with keys in snake_case
     * @return metadata with keys in camelCase
     */
    protected Map<String, String> convertMetadataKeysToCamelCase(Map<String, String> metadata) {
        Map<String, String> result = new HashMap<>();
        metadata.keySet().forEach(key ->
                result.put(CaseUtils.snakeCaseToCamelCase(key), metadata.get(key)));
        return result;
    }

    /**
     * Convert metadata keys from camelCase to snake_case
     *
     * @param metadata metadata with keys in camelCase
     * @return metadata with keys in snake_case
     */
    protected Map<String, String> convertMetadataKeysToSnakeCase(Map<String, String> metadata) {
        Map<String, String> result = new HashMap<>();
        metadata.keySet().forEach(key ->
                result.put(CaseUtils.camelCaseToSnakeCase(key), metadata.get(key)));
        return result;
    }

    /**
     * Construct jsonObject from metadata map and data json string
     * For metadata - filter out only those defined by schema (prefixed with "schema")
     * For data - convert the input jsonString to a JsonObject and add it to "data" element
     *
     * @param metadata    metadata
     * @param dataJsonStr data as json string
     * @return a json object
     */
    protected JsonObject constructJsonObjectInternal(Map<String, String> metadata, String dataJsonStr) {
        // construct the json object
        JsonObject jsonObject = new JsonObject();

        // add metadata
        metadata.keySet().forEach(key -> {
            // add only schema-defined attributes
            // schema-defined attributes will have "schema" prefix
            if (key.startsWith("schema-")) {
                String keyWithoutPrefix = key.substring("schema-".length());
                jsonObject.put(keyWithoutPrefix, metadata.get(key));
            }
        });

        // add data
        JsonObject data = JsonObject.fromJson(dataJsonStr).get();
        jsonObject.put("data", data);
        return jsonObject;
    }

    /**
     * Remove the "schema" prefix from the keys in the metadata
     *
     * @param metadataWithPrefix metadata with "schema" prefixed keys (usually when fetched straight from S3)
     * @return metadata without "schema" prefixed keys
     */
    protected Map<String, String> removeSchemaPrefixFromMetadata(Map<String, String> metadataWithPrefix) {
        // need to remove the prefix "schema" in schema-defined attributes
        Map<String, String> metadata = new HashMap<>();
        for (String key : metadataWithPrefix.keySet()) {
            // schema-defined attributes will have "schema" prefix, need to remove them
            if (key.startsWith("schema-")) {
                String keyWithoutPrefix = key.substring("schema-".length());
                metadata.put(keyWithoutPrefix, metadataWithPrefix.get(key));
            } else {
                metadata.put(key, metadataWithPrefix.get(key));
            }
        }
        return metadata;
    }

    protected void isValidSchemaIdAndVersionForUpdate(
            String schemaId,
            int schemaVersion,
            Map<String, String> metadata) throws BadRequestException {

        // check schemaId
        String schemaIdFromMetadata = metadata.get(SCHEMA_ID);
        if (isEmpty(schemaId) || isEmpty(schemaIdFromMetadata)) {
            throw new BadRequestException("Invalid schemaId=" + schemaId
                    + " : either the schemaId that was passed or fetched from metadata is empty");
        }
        if (!schemaId.equals(schemaIdFromMetadata)) {
            throw new BadRequestException("Invalid schemaId=" + schemaId
                    + " : must be same as the previous one");
        }

        // check schemaVersion
        if (isNull(schemaVersion) || isEmpty(metadata.get(SCHEMA_VERSION))) {
            throw new BadRequestException("Invalid schemaVersion=" + schemaId
                    + " : either the schemaVersion that was passed or fetched from metadata is empty");
        }
        int schemaVersionFromMetadata = Try.of(() -> Integer.parseInt(metadata.get(SCHEMA_VERSION)))
                .orElseThrow(throwable -> new BadRequestException("Invalid schemaVersion=" + schemaVersion
                        + " : failed to parse schemaVersion from metadata"));

        // schemaVersion cannot be lower than the previous version
        if (schemaVersion < schemaVersionFromMetadata) {
            throw new BadRequestException("Invalid schemaVersion=" + schemaVersion
                    + " : cannot update to a lower version of the schema");
        }
    }

    /**
     * Internal method to validate if a modeled json object is valid
     *
     * @param jsonObject  jsonObject
     * @param keyRelative keyRelative
     * @return a boolean value indicating if the json object is valid
     */
    protected Try<Boolean> validateJsonObject(JsonObject jsonObject, String keyRelative) {
        String schemaId;
        int schemaVersion;
        try {
            schemaId = getSchemaIdFromJsonObject(jsonObject);
            schemaVersion = getSchemaVersionFromJsonObject(jsonObject);
            Schema schema = schemaValidator.getSchema(schemaId, schemaVersion);
            if (schema == null) {
                return Try.failure(schemaNotFoundException(schemaId, schemaVersion));
            }
            schemaValidator.validateData(schema, JsonUtils.fromString(jsonObject.toString())).get();
            return Try.success(true);
        } catch (Exception e) {
            contextLogger.error(
                    String.format("Schema validation failed for key:%s", keyRelative), e);
            return Try.failure(e);
        }
    }

    protected Map<String, String> extractMetadataFromJsonObject(JsonObject jsonObject) {
        Map<String, String> metadata = new HashMap<>();
        jsonObject.getMap().keySet().forEach(key -> {
            if (key.equals(JsonAttributes.DATA)) {
                // try to search for partnerNodeId in "data" element
                String dataStr = jsonObject.getMap().get(JsonAttributes.DATA).toString();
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
        return metadata;
    }

    /**
     * is delta calculation is needed
     *
     * @return if true if delta calculation is needed, else return false
     */
    protected boolean isDeltaCalculationNeeded(JsonObject jsonObject) {
        // todo: use ProcessChainUtils.isDeltaCalculationNeeded() once available
        return true;
    }

    /**
     * Internal implementation to handle pipeline request to process -
     * - custom schema validation
     * - custom business rules validation
     * - generating fact message
     *
     * @param objectFromRequest objectFromRequest
     * @param objectFromStore   objectFromStore
     * @param action            action
     * @return PipelineRequestContextPack
     * @throws Exception in case of unable to process the pipeline request
     */
    protected Single<PipelineRequestContextPack> processPipelineRequest(
            JsonObject objectFromRequest, JsonObject objectFromStore, FactGenerator.Action action) throws Exception {

        // build the Pipeline Context
        PipelineRequestContextPack pack = new PipelineRequestContextPack();
        pack.setContextLogger(contextLogger);

        // todo: need to replace the below with the actual model that is fetched from MDM
        JsonNode dataModel = ProcessChainUtils.createEmptyNode();

        PipelineRequestContext context = PipelineRequestContext.builder()
                .setDataModel(dataModel)
                .setObjectId(ProcessChainUtils.extractId(dataModel).get())
                .setBusinessObjectName(ProcessChainUtils.extractObjectType(dataModel).get())
                .setBusinessObjectVersion(ProcessChainUtils.extractDataVersion(dataModel).get())
                .setOnBehalfOfApplication("onBehalfOfApplication")
                .setPayloadFromRequest(ProcessChainUtils.convertToJsonNodeFromJsonObject(objectFromRequest))
                .setPayloadFromStore(ProcessChainUtils.convertToJsonNodeFromJsonObject(objectFromStore))
                .setAction(action)
                .setReasonForChange("")
                .build();
        pack.setPipelineRequestContextList(Arrays.asList(context));

        WriteRequestProcessorChain writeRequestProcessorChain = new WriteRequestProcessorChain(contextLogger);
        return writeRequestProcessorChain.handle(pack)
                .doOnSuccess(contextPack -> {
                    contextLogger.info("Successfully processed pipeline request");
                })
                .doOnError(e -> {
                    contextLogger.error("Failed to process pipeline request", e);
                });
    }

    /*
        Exceptions
     */

    protected BadRequestException emptyKeyRelativeException() {
        return new BadRequestException("keyRelative cannot be empty");
    }

    protected NotFoundException keyRelativeNotFoundException(String keyRelative) {
        return new NotFoundException(String.format("keyRelative %s not found", keyRelative));
    }

    protected BadRequestException keyAlreadyExistsException(String keyRelative) {
        return new BadRequestException(String.format("keyRelative %s already exists", keyRelative));
    }

    protected NotFoundException schemaNotFoundException(String schemaId, int schemaVersion) {
        return new NotFoundException(String.format("Schema not found, schemaId:%s, schemaVersion:%d",
                schemaId, schemaVersion));
    }

    protected AccessDeniedException accessDeniedException() {
        return new AccessDeniedException("Access Denied");
    }

    protected AccessDeniedException accessDeniedException(String message) {
        return new AccessDeniedException(message);
    }

    private Single<Boolean> hasAccessToS3Object(S3TypeEnum s3TypeEnum, S3Object s3Object) {
        return getObjectMetadata(getBucketByType(s3TypeEnum), s3Object.key())
                .map(metadata -> hasAccess(s3Object.key(), metadata))
                .onErrorResumeNext(e -> {
                    contextLogger.debug("Failed to verify if the user has access on object: {}", s3Object.key(), e);
                    return Single.just(false);
                });
    }

    /**
     * Check if linking is enabled. Linking is enabled if:
     * 1. LinkingOn flag is true and linkingOffObject list is empty OR
     * 2. LinkingOn flag is true and linkinOffObject list is not empty but the record's schema is NOT in the list
     *
     * @param objectType            objectType of the record
     * @param isLinkingOn           flag for linking based access control
     * @param linkingOffObjectTypes list of object types on which linking is not applied
     * @return isLinkingEnabled
     */
    public static boolean isLinkingEnabled(String objectType, boolean isLinkingOn, Set<String> linkingOffObjectTypes) {
        return isLinkingOn
                && (CollectionUtils.isEmpty(linkingOffObjectTypes)
                || (!CollectionUtils.isEmpty(linkingOffObjectTypes) && !linkingOffObjectTypes.contains(objectType)));
    }

    /**
     * Publish fact message using MessageClientRx
     *
     * @param contextPack contextPack
     * @return PipelineRequestContextPack
     * @throws WvClientException in case of MessageClientRx is not initialized
     */
    public PipelineRequestContextPack publishFactMessageRx(PipelineRequestContextPack contextPack)
            throws WvClientException {
        if (messageClientRx == null) {
            String message = "Unable to publish fact message: MessageClientRx passed to S3ClientRx instance is null";
            contextLogger.info(message);
            throw new WvClientException(message);
        }

        contextPack.getPipelineRequestContextList()
                .stream()
                .filter(context -> context.getDataMeshFactMessage() != null)
                .forEach(context -> {
                    DatameshPipelineManagerDataMeshFactV1 factMessage = context.getDataMeshFactMessage();
                    this.messageClientRx.publishFact(ProcessChainUtils.DATAMESH_FACT_MESSAGE_TYPE, factMessage)
                            .doOnComplete(() -> contextLogger.info("Successfully published fact message"))
                            .doOnError(e -> contextLogger.error("Failed to publish fact message", e));
                });

        return contextPack;
    }

    /**
     * Publish fact message using MessageClient (non-rx)
     *
     * @param contextPack contextPack
     * @return PipelineRequestContextPack
     * @throws WvClientException in case of MessageClient is not initialized
     */
    public PipelineRequestContextPack publishFactMessage(PipelineRequestContextPack contextPack)
            throws WvClientException {
        if (messageClient == null) {
            String message = "Unable to publish fact message: MessageClient passed to S3Client instance is null";
            contextLogger.info(message);
            throw new WvClientException(message);
        }

        contextPack.getPipelineRequestContextList()
                .stream()
                .filter(context -> context.getDataMeshFactMessage() != null)
                .forEach(context -> {
                    DatameshPipelineManagerDataMeshFactV1 factMessage = context.getDataMeshFactMessage();
                    this.messageClientRx.publishFact(ProcessChainUtils.DATAMESH_FACT_MESSAGE_TYPE, factMessage)
                            .doOnComplete(() -> contextLogger.info("Successfully published fact message"))
                            .doOnError(e -> contextLogger.error("Failed to publish fact message", e));
                });

        return contextPack;
    }
}
