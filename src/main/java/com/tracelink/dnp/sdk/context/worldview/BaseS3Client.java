package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.models.s3.DynamicS3;
import com.tracelink.dnp.sdk.models.s3.EphemeralS3;
import com.tracelink.dnp.sdk.models.s3.IS3Category;
import com.tracelink.dnp.sdk.models.s3.S3BucketConfiguration;
import com.tracelink.dnp.sdk.models.s3.S3Configuration;
import com.tracelink.dnp.sdk.models.s3.StaticS3;
import com.tracelink.dnp.sdk.utils.CaseUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;
import org.apache.commons.lang3.StringUtils;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedGetObjectRequest;

import java.net.URISyntaxException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

import static java.util.Objects.isNull;
import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.join;

/*
    Contains common code shared by S3ClientImpl and S3ClientRxImpl
 */
public abstract class BaseS3Client {

    protected Map<String, S3BucketConfiguration> bucketMap;
    protected Map<Class<? extends IS3Category>, List<String>> s3TypeToBucketMap;
    protected String defaultBucketName;

    protected final S3Presigner presigner;
    protected final String dataspace;
    protected final String application;
    protected final String ownerId;

    protected final ContextLogger contextLogger;
    protected final S3Configuration s3Configuration;
    protected final S3Client s3Client;
    protected final S3AsyncClient s3AsyncClient;

    // type of buckets supported
    protected static final List<Class<? extends IS3Category>> S3_BUCKET_TYPE_CLASSES =
            Lists.newArrayList(DynamicS3.class, StaticS3.class, EphemeralS3.class);

    /**
     * Constructor
     *
     * @param eventHeaders  eventHeaders from dnp context
     * @param clientConfig  aws client configuration
     * @param s3Client      instance of aws s3 client
     * @param s3AsyncClient instance of aws s3 async client
     * @param contextLogger context logger
     */
    protected BaseS3Client(EventHeaders eventHeaders,
                           AwsClientConfiguration clientConfig,
                           S3Client s3Client,
                           S3AsyncClient s3AsyncClient,
                           ContextLogger contextLogger) {

        this.dataspace = eventHeaders.dataSpace();
        this.application = eventHeaders.appName();
        this.ownerId = eventHeaders.ownerId();

        this.contextLogger = contextLogger;
        this.s3Configuration = clientConfig.getS3Configuration();
        this.s3Client = s3Client;
        this.s3AsyncClient = s3AsyncClient;

        this.presigner = S3Presigner.builder()
                .credentialsProvider(clientConfig.getCredentialsProvider())
                .region(clientConfig.getRegion())
                .build();

        Try.run(this::initialize)
                .onFailure(e -> contextLogger.error("Failed to initialize s3 instance", e))
                .orElseThrow(e -> new RuntimeException("Failed to initialize S3", e));
    }

    private void initialize() throws Exception {

        if (isNull(s3Configuration)) {
            throw new NullPointerException("s3Configuration is null");
        }

        Try.run(() -> parseBuckets(s3Configuration))
                .orElseThrow(throwable -> new Exception("Could not parse buckets for S3 client.", throwable));

        bucketMap.forEach((key, value) -> contextLogger.info("Bucket: " + key + " => " + value));

        s3TypeToBucketMap.forEach((key, value) ->
                contextLogger.info("Category: " + key.getSimpleName() + ", Bucket: " + join(value, ",")));

        String archiveBucket = bucketMap.values().stream()
                .filter(S3BucketConfiguration::getArchiveBucket)
                .map(S3BucketConfiguration::getBucketName)
                .findAny()
                .orElse(null);

        if (!isEmpty(archiveBucket)) {
            contextLogger.info("Archiving is configured to use bucket " + archiveBucket);
        } else {
            contextLogger.info("S3 archiving is not configured");
        }

        for (Class<? extends IS3Category> c : S3_BUCKET_TYPE_CLASSES) {
            if (!s3TypeToBucketMap.containsKey(c)) {
                throw new Exception("S3CategoryToBucketMap must define a mapping for " + c);
            }
        }

        for (String bucketName : s3TypeToBucketMap.values().stream()
                .flatMap(List::stream)
                .collect(Collectors.toList())) {
            if (!bucketMap.containsKey(bucketName)) {
                throw new Exception("Unknown bucket: " + bucketName);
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

        contextLogger.info("Buckets:[" + join(bucketNameStrings, ", ") + "]");
        contextLogger.info("Archive Bucket: " + Maybe.just(Try.ofNullable(archiveBucketName).orElse("--")));

    }

    private void parseBuckets(S3Configuration s3Configuration) throws Exception {
        int numberOfDefaultBuckets = (int) s3Configuration.getConfiguredBuckets().stream()
                .filter(S3BucketConfiguration::getDefaultBucket).count();

        if (numberOfDefaultBuckets == 0) {
            throw new Exception("One default s3 bucket must be configured");
        } else if (numberOfDefaultBuckets > 1) {
            throw new Exception("Only one default s3 bucket must be configured");
        }

        int numberOfArchiveBuckets = (int) s3Configuration.getConfiguredBuckets().stream()
                .filter(S3BucketConfiguration::getArchiveBucket).count();

        if (numberOfArchiveBuckets == 0) {
            throw new Exception("One archive s3 bucket must be configured");
        } else if (numberOfArchiveBuckets > 1) {
            throw new Exception("Only one archive s3 bucket must be configured");
        }

        if (s3Configuration.getConfiguredBuckets().stream()
                .map(S3BucketConfiguration::getBucket).anyMatch(StringUtils::isEmpty)) {
            throw new Exception("Bucket cannot be null");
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
            // TODO: Would like to convert to remove the mutable hashmap, but need to figure out
            //  how to get the above to compile
            Map<Class<? extends IS3Category>, List<String>> mapping = Maps.newHashMap();

            s3Configuration.getS3Category2BucketMappings().forEach(m -> {

                Try<Class<? extends IS3Category>> clazzTry = Try.of(() -> S3_BUCKET_TYPE_CLASSES.stream()
                        .filter(is3Category -> (Objects.equals(Optional.ofNullable(is3Category)
                                .map(Class::getSimpleName)
                                .orElse(""), m.getS3Category())))
                        .findFirst().orElseThrow(() -> new Exception("s3Type class not found "
                                + m.getS3Category())));

                clazzTry.onSuccess(clazz -> mapping.put(clazz, m.getBucketList()));
            });

            s3Configuration.setS3Category2BucketMap(mapping);
            return mapping;
        }
    }


    public Map<Class<? extends IS3Category>, List<String>> getS3TypeToBucketMap() {
        return s3TypeToBucketMap;
    }

    public Map<String, S3BucketConfiguration> getBucketMap() {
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

            case DYNAMIC:
            default:
                // For now we'll return the Dynamic type for default.
                return getBucketByType(DynamicS3.class);
        }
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

    /**
     * Internal implementation to get the presigned url
     *
     * @param s3TypeEnum                 s3TypeEnum
     * @param keyRelative                keyRelative
     * @param signatureDurationInMinutes signatureDurationInMinutes
     * @return presigned url string
     * @throws NotFoundException  NotFoundException
     * @throws URISyntaxException URISyntaxException
     */
    protected String getPresignedUrlInternal(S3TypeEnum s3TypeEnum, String keyRelative, int signatureDurationInMinutes)
            throws NotFoundException, URISyntaxException {
        final String bucket = this.getBucketByType(s3TypeEnum);
        final String fullKey = this.generateKey(s3TypeEnum, keyRelative);

        if (doesObjectExist(bucket, fullKey)) {

            GetObjectRequest getObjectRequest =
                    GetObjectRequest.builder()
                            .bucket(bucket)
                            .key(fullKey)
                            .build();

            // Create a GetObjectPresignRequest to specify the signature duration
            GetObjectPresignRequest getObjectPresignRequest =
                    GetObjectPresignRequest.builder()
                            .signatureDuration(Duration.ofMinutes(signatureDurationInMinutes))
                            .getObjectRequest(getObjectRequest)
                            .build();

            PresignedGetObjectRequest presignedRequest =
                    presigner.presignGetObject(getObjectPresignRequest);

            return presignedRequest.url().toURI().toString();
        }
        throw new NotFoundException(
                String.format("Cannot get presigned URL since the bucket %s, key %s does not exist",
                        bucket,
                        fullKey));
    }

    /*
     * Internal implementation to check if object exists.
     *
     * NOTE: this should be used for all internal calls, so we aren't double dipping to get bucket or build key
     *
     * @param bucket S3 bucketName
     * @param fullKey prefix + keyRelative
     * @return Boolean
     */
    protected Boolean doesObjectExist(String bucket, String fullKey) {
        if (!isEmpty(fullKey)) {
            HeadObjectRequest request = HeadObjectRequest.builder()
                    .bucket(bucket)
                    .key(fullKey)
                    .build();

            try {
                HeadObjectResponse response = s3Client.headObject(request);
                return true;
            } catch (NoSuchKeyException e) {
                return false;
            }
        }
        return false;
    }

    /**
     * Internal implementation to check if object exists
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return Boolean
     */
    protected Boolean doesObjectExistInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        if (!isEmpty(keyRelative)) {
            return doesObjectExist(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative));
        }
        return false;
    }

    /**
     * Internal implementation to get the object's metadata
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return metadata map
     */
    protected Map<String, String> getObjectMetadataInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        if (!isEmpty(keyRelative)) {
            String bucket = getBucketByType(s3TypeEnum);
            String fullKey = generateKey(s3TypeEnum, keyRelative);
            HeadObjectRequest request = HeadObjectRequest.builder()
                    .bucket(bucket)
                    .key(fullKey)
                    .build();
            try {
                HeadObjectResponse response = s3Client.headObject(request);
                return response.metadata();
            } catch (NoSuchKeyException e) {
                contextLogger.info(
                        String.format("Trying to get metadata for object, which does not exists (bucket=%s, key=%s)",
                                bucket, fullKey));
            }
        }
        return null;
    }

    /**
     * Internal implementation to get the object's metadata with fullKey
     *
     * @param s3TypeEnum s3TypeEnum
     * @param fullKey    fullKey
     * @return metadata map
     */
    protected Map<String, String> getObjectMetadataInternalWithFullKey(S3TypeEnum s3TypeEnum, String fullKey) {
        if (!isEmpty(fullKey)) {
            String bucket = getBucketByType(s3TypeEnum);
            HeadObjectRequest request = HeadObjectRequest.builder()
                    .bucket(bucket)
                    .key(fullKey)
                    .build();
            try {
                HeadObjectResponse response = s3Client.headObject(request);
                return response.metadata();
            } catch (NoSuchKeyException e) {
                contextLogger.info(
                        String.format("Trying to get metadata for object, which does not exists (bucket=%s, key=%s)",
                                bucket, fullKey));
            }
        }
        return null;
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
    protected ListObjectsV2Response listObjectsInternal(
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
        ListObjectsV2Response responseFromS3 = s3Client.listObjectsV2(requestBuilder.build());

        // access control
        List<S3Object> filteredObjects = new ArrayList<>();
        responseFromS3.contents().forEach(s3Object -> {
            Map<String, String> metadata =
                    constructMetadataFromS3Internal(getObjectMetadataInternalWithFullKey(s3TypeEnum, s3Object.key()));

            // add to list only if the user has access
            if (hasOwnerAccess(metadata) || hasPartnerAccess(metadata)) {
                filteredObjects.add(s3Object);
            }
        });

        return ListObjectsV2Response.builder()
                .isTruncated(responseFromS3.isTruncated())
                .contents(filteredObjects) // adding only filtered objects
                .name(responseFromS3.name())
                .prefix(responseFromS3.prefix())
                .delimiter(responseFromS3.delimiter())
                .maxKeys(responseFromS3.maxKeys())
                .commonPrefixes(responseFromS3.commonPrefixes())
                .encodingType(responseFromS3.encodingType())
                .keyCount(responseFromS3.keyCount())
                .continuationToken(responseFromS3.continuationToken())
                .nextContinuationToken(responseFromS3.nextContinuationToken())
                .startAfter(responseFromS3.startAfter()).build();
    }

    /**
     * Get schemaId from metadata
     *
     * @param metadata metadata
     * @return schemaId
     * @throws BadRequestException if schemaId is not found
     */
    protected String getSchemaIdFromMetadata(Map<String, String> metadata) throws BadRequestException {
        // check if null
        if (metadata == null) {
            throw new BadRequestException("metadata is null");
        }

        // check if metadata contains schemaId and is not empty
        if (metadata.containsKey("schemaId") && !StringUtils.isEmpty(metadata.get("schemaId"))) {
            return metadata.get("schemaId");
        } else {
            throw new BadRequestException("metadata does not contain schemaId or is empty");
        }
    }

    /**
     * Get schemaVersion in metadata
     *
     * @param metadata metadata
     * @return schemaVersion
     * @throws BadRequestException if schemaVersion is not found
     */
    protected int getSchemaVersionFromMetadata(Map<String, String> metadata) throws BadRequestException {
        // check if null
        if (metadata == null) {
            throw new BadRequestException("metadata is null");
        }

        // check if metadata contains schemaId and is not empty
        if (metadata.containsKey("schemaVersion") && !StringUtils.isEmpty(metadata.get("schemaVersion"))) {
            try {
                return Integer.parseInt(metadata.get("schemaVersion"));
            } catch (Exception e) {
                throw new BadRequestException("schemaVersion in metadata must be an integer");
            }
        } else {
            throw new BadRequestException("metadata does not contain schemaId or is empty");
        }
    }

    /**
     * Check if the user has access to an object as owner
     *
     * @param metadata S3 metadata
     * @return boolean
     */
    protected boolean hasOwnerAccess(Map<String, String> metadata) {
        // TODO: Implement logic to check for owner access
        // Note: If using metadata directly fetched from S3, the keys will be in lowercase (AWS-design)
        // need to use "ownerid" instead of "ownerId"
        return true;
    }

    /**
     * Check if the user has access to an object as partner
     *
     * @param metadata S3 metadata
     * @return boolean
     */
    protected boolean hasPartnerAccess(Map<String, String> metadata) {
        // TODO: Implement logic to check for partner access
        // Note: If using metadata directly fetched from S3, the keys will be in lowercase (AWS-design)
        // need to use "partnerid" instead of "partnerId"
        return true;
    }

    /**
     * Construct metadata to add it to jsonObject from AWS returned metadata
     * (keys are in snake_case, needs to be converted to camelCase)
     *
     * @param metadataFromS3 metadataFromS3 (keys are in snake_case)
     * @return metadata with keys in camelCase
     */
    protected Map<String, String> constructMetadataFromS3Internal(Map<String, String> metadataFromS3) {
        Map<String, String> metadata = new HashMap<>();
        metadataFromS3.keySet().forEach(key ->
                metadata.put(CaseUtils.snakeCaseToCamelCase(key), metadataFromS3.get(key)));
        return metadata;
    }

    /**
     * Construct metadata to add it to AWS metadata
     * (keys are in camelCase, needs to be converted to snake_case)
     *
     * @param metadata metadataToS3 (keys are in camelCase)
     * @return metadata with keys in snake_case
     */
    protected Map<String, String> constructMetadataToS3Internal(Map<String, String> metadata) {
        Map<String, String> metadataToS3 = new HashMap<>();
        metadata.keySet().forEach(key ->
                metadataToS3.put(CaseUtils.camelCaseToSnakeCase(key), metadata.get(key)));
        return metadataToS3;
    }

    /**
     * Construct jsonObject from metadata map and data json string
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
            if (key.startsWith("schema")) {
                String keyWithoutPrefix = key.split("schema")[1];
                jsonObject.put(keyWithoutPrefix, metadata.get(key));
            }
        });

        // add data
        JsonObject data = JsonObject.fromJson(dataJsonStr).get();
        jsonObject.put("data", data);
        return jsonObject;
    }

    /*
        Exceptions
     */
    protected InternalServerErrorException throwInternalServerError(Throwable throwable) {
        return new InternalServerErrorException("IntervalServerError [500]", throwable);
    }

    protected NotFoundException createNotFoundException(String bucket, String fullKey) {
        return new NotFoundException(String.format("S3 object in bucket %s with fullKey %s does not exist",
                bucket,
                fullKey));
    }

    protected BadRequestException keyRelativeEmptyException() {
        return new BadRequestException("keyRelative cannot be empty");
    }

    protected AccessDeniedException throwAccessDeniedException(Throwable throwable) {
        return new AccessDeniedException("Access Denied", throwable);
    }
}
