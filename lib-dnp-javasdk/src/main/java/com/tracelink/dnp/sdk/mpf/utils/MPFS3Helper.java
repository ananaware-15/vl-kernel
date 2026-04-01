/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.utils.exceptions.DecodeException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.StringUtils;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.Tag;
import software.amazon.awssdk.services.s3.model.Tagging;

import java.net.URI;
import java.net.URL;
import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MULTIREGION_S3_STATIC_COPY_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MULTIREGION_S3_TRANSFER_COPY_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.S3_GENERATEPRESIGNEDURL_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.S3_PAYLOAD_COPY_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.S3_READ_REQUEST_LATENCY_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.S3_WRITE_REQUEST_LATENCY_TIMER;

/**
 * Mpf s3 helper class handles retrieving and storing mpf messages to and from s3.
 * <p>
 * Created 10JUN2020
 *
 * @author jlaske
 */
public class MPFS3Helper {
    public static final String UTC_TIMEZONE_ID = "Etc/UTC";
    public static final String S3_CLASS_SEPARATOR = "-";
    private final ContextLogger contextLogger;
    private final Timer s3ReadMetricTimer;
    private final Timer s3WriteMetricTimer;
    private final Timer s3CopyPayloadTimer;
    private final Timer s3GeneratePresignedUrlTimer;
    protected final Timer multiRegionStaticCopyTimer;
    protected final Timer multiRegionTransferCopyTimer;
    private final MPFS3Client mpfs3Client;
    static final String PRESIGNED_URL_COPY_FAILED =
            "Error occurred during copy of presignedUrl field [%s] of payload with schema name %s";
    static final String PRESIGNED_URL_COPY_WARN =
            "Error occurred during copy of presignedUrl field [%s], will try to finish publishing the message";
    static final String PRESIGNED_URL_GENERATE_FAILED =
            "Failed to generate presignedUrl for field %s of payload with schema name %s";
    private static final Pattern MPFS3PATHPATTERN =
            Pattern.compile("^mpf-system/[0-9|a-f]{2}/dataspace=.+/ownerId=.+", Pattern.CASE_INSENSITIVE);
    private static final Pattern MPFLEGACYS3PATHPATTERN =
            Pattern.compile("^(static/|transfer/).+/mpf-system/\\d{8}/.+/.+", Pattern.CASE_INSENSITIVE);
    private static final Pattern MPFLEGACYS3STATICPATHPATTERN = Pattern.compile("^(static/).+/mpf-system/\\d{8}/.+/.+",
            Pattern.CASE_INSENSITIVE);

    /**
     * Parameterized Constructor.
     *
     * @param contextLogger         the context logger.
     * @param moduleContext         the moduleContext.
     * @param preSignedUrlExpiry    Expiry value for static bucket pre-signed URLs
     */
    public MPFS3Helper(ContextLogger contextLogger, ModuleContext moduleContext, Integer preSignedUrlExpiry) {
        this.contextLogger = contextLogger;
        this.mpfs3Client = new MPFS3Client(contextLogger, moduleContext, preSignedUrlExpiry);

        //Metrics
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        s3ReadMetricTimer = metricRegistry.timer(this.getClass(), S3_READ_REQUEST_LATENCY_TIMER);
        s3WriteMetricTimer = metricRegistry.timer(this.getClass(), S3_WRITE_REQUEST_LATENCY_TIMER);
        s3CopyPayloadTimer = metricRegistry.timer(this.getClass(), S3_PAYLOAD_COPY_TIMER);
        s3GeneratePresignedUrlTimer = metricRegistry.timer(this.getClass(), S3_GENERATEPRESIGNEDURL_TIMER);
        multiRegionStaticCopyTimer = metricRegistry.timer(this.getClass(), MULTIREGION_S3_STATIC_COPY_TIMER);
        multiRegionTransferCopyTimer = metricRegistry.timer(this.getClass(), MULTIREGION_S3_TRANSFER_COPY_TIMER);
    }

    /**
     * Parameterized Constructor.
     *
     * @param contextLogger the context logger.
     * @param moduleContext the moduleContext.
     */
    public MPFS3Helper(ContextLogger contextLogger, ModuleContext moduleContext) {
        this(contextLogger, moduleContext, null);
    }

    /**
     * Writes a v2 message object to S3
     *
     * @param fullKey    Full key of object
     * @param bytes      the object in bytes
     * @param s3TypeEnum S3 bucket type where message object should be written
     * @return the result of the PutObject operation
     */
    public Completable putObjectAsBytes(String fullKey, byte[] bytes, S3TypeEnum s3TypeEnum) {
        return mpfs3Client.putObjectAsBytes(fullKey, bytes, s3TypeEnum).ignoreElement();
    }

    /**
     * Writes a transaction object to S3 that needs metadata
     *
     * @param fullKey    Full key of object
     * @param bytes      the object in bytes
     * @param s3TypeEnum S3 bucket type where message object should be written
     * @param metadata   Metadata for modeled objects such as Transactions
     * @return the result of the PutObject operation
     */
    protected Completable putTransactionObjectAsBytes(
            String fullKey, byte[] bytes, S3TypeEnum s3TypeEnum, Map<String, String> metadata) {
        return mpfs3Client.putObjectAsBytes(fullKey, bytes, s3TypeEnum, metadata).ignoreElement();
    }

    /**
     * Retrieves the MPF V2 Message from s3.
     *
     * @param messageStackEntry Message stack entry describing message to retrieve
     * @param logger            ContextLogger
     * @return Single of get object response containing json string of object retrieved from s3
     */
    public Single<ResponseBytes<GetObjectResponse>> getMPFMessageFromS3(MessageStackEntry messageStackEntry,
                                                                        ContextLogger logger) {
        return getMPFMessageFromS3(MessageKeyUtils.determineS3MessageKey(messageStackEntry), logger);
    }

    /**
     * Retrieves the latest version of an MPF V2 Message from s3.
     *
     * @param s3MessageKey  full s3 key of object to get
     * @param logger        ContextLogger
     * @return Single of get object response containing json string of object retrieved from s3
     */
    public Single<ResponseBytes<GetObjectResponse>> getMPFMessageFromS3(String s3MessageKey, ContextLogger logger) {
        contextLogger.debug(() -> "getMPFMessageFromS3() key: " + s3MessageKey);
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> mpfs3Client.readV2MessageFromS3(s3MessageKey, null, logger)
                        .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer)));
    }

    /**
     * Retrieves the specified version of an MPF V2 Message from s3.
     *
     * @param s3MessageKey  full s3 key of object to get
     * @param s3VersionId   version id of s3 object to get
     * @param messageLogger logger from the message being processed
     * @return json string of object retrieved from s3
     */
    public Single<String> getMPFMessageFromS3(String s3MessageKey,
                                              String s3VersionId,
                                              ContextLogger messageLogger) {
        messageLogger.debug("getMPFMessageFromS3() key: {}", s3MessageKey);
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> mpfs3Client.readV2MessageFromS3(s3MessageKey, s3VersionId, messageLogger)
                        .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer)))
                .map(responseBytes -> {
                    String responseString = new String(responseBytes.asByteArray());
                    messageLogger.debug(() -> "Response string from s3: " + MessageUtils
                            .censorSensitiveData(responseString));
                    return responseString;
                });
    }

    /**
     * Retrieves the latest version of an MPF V2 Message from s3 transfer bucket
     *
     * @param s3MessageKey  full s3 key of object to get
     * @param messageLogger logger from the message being processed
     * @return json string of object retrieved from s3
     */
    public Single<String> getMPFMessageFromS3Transfer(String s3MessageKey,
                                                             ContextLogger messageLogger) {
        messageLogger.debug(() -> "getMPFMessageFromS3Transfer() key: " + s3MessageKey);
        return mpfs3Client.readV2MessageFromS3Transfer(s3MessageKey, messageLogger)
                .map(responseBytes -> {
                    String responseString = new String(responseBytes.asByteArray());
                    messageLogger.debug(() -> "Response string from s3: " + MessageUtils
                            .censorSensitiveData(responseString));
                    return responseString;
                });
    }

    /**
     * Retrieves the MPF V2 Message from s3.
     *
     * @param messageStackEntry Stack entry corresponding to message to get from s3
     * @param getLatestVersion  False to get the version specified on stack entry. True to get the latest.
     * @param messageLogger     the logger from message being processed
     * @return decoded message object retrieved from s3 updated with the version that was retrieved
     */
    public Single<Message> getAndDecodeS3File(MessageStackEntry messageStackEntry,
                                              boolean getLatestVersion,
                                              ContextLogger messageLogger) {
        Single<Message> decodedMessage;
        if (getLatestVersion) {
            decodedMessage = getMPFMessageFromS3(messageStackEntry, messageLogger)
                    .flatMap(responseBytes -> {
                        String responseString = new String(responseBytes.asByteArray());
                        String versionId = responseBytes.response().versionId();
                        messageLogger.debug(() -> "Response string from s3 for version [" + versionId + "]: "
                                + MessageUtils.censorSensitiveData(responseString));
                        return com.tracelink.dnp.utils.parser.Json.IMPL.decodeValueRelaxed(responseString,
                                        Message.class)
                                .toSingle()
                                .onErrorResumeNext(ex -> Single.error(new DecodeException("Failed to decode s3 file to "
                                        + "Message class with key: "
                                        + MessageKeyUtils.determineS3MessageKey(messageStackEntry)
                                        + ", and version: " + messageStackEntry.getS3VersionId(), ex)))
                                .map(message -> message.withS3VersionId(versionId));
                    });
        } else {
            decodedMessage = getAndDecodeS3File(messageStackEntry, messageLogger)
                    .map(message -> message.withS3VersionId(messageStackEntry.getS3VersionId()));
        }
        return decodedMessage;
    }

    /**
     * Retrieves the MPF V2 Message from s3.
     *
     * @param messageStackEntry Message stack entry describing message to retrieve
     * @param logger            the logger from message being processed
     * @return decoded message object retrieved from s3
     */
    public Single<Message> getAndDecodeS3File(MessageStackEntry messageStackEntry,
                                              ContextLogger logger) {
        return getMPFMessageFromS3(MessageKeyUtils.determineS3MessageKey(messageStackEntry),
                messageStackEntry.getS3VersionId(), logger)
                .map(responseString ->
                        com.tracelink.dnp.utils.parser.Json.IMPL.decodeValueRelaxed(responseString, Message.class)
                                .orElseThrow(ex -> new DecodeException("Failed to decode s3 file to Message class with"
                                        + " key: " + MessageKeyUtils.determineS3MessageKey(messageStackEntry)
                                        + " and version: " + messageStackEntry.getS3VersionId(), ex)));
    }

    /**
     * Retrieves the latest version of an MPF V2 Message from s3.
     *
     * @param s3MessageKey  full s3 key of message to get from s3
     * @param messageLogger the logger from message being processed
     * @return json string of object retrieved from s3
     */
    public Single<Message> getAndDecodeS3File(String s3MessageKey,
                                              ContextLogger messageLogger) {
        return getMPFMessageFromS3(s3MessageKey, messageLogger)
                .map(responseBytes -> {
                    String responseString = new String(responseBytes.asByteArray());
                    String versionId = responseBytes.response().versionId();
                    messageLogger.debug(() -> "Response string for version " + versionId + " from s3: " + MessageUtils
                            .censorSensitiveData(responseString));
                    return com.tracelink.dnp.utils.parser.Json.IMPL.decodeValueRelaxed(responseString, Message.class)
                            .map(message -> message.withS3VersionId(versionId))
                            .orElseThrow(ex -> new DecodeException("Failed to decode s3 file to Message class with"
                                    + " key: " + s3MessageKey, ex));
                });
    }

    /**
     * Retrieves the specified version of an MPF V2 Message from s3.
     *
     * @param s3MessageKey  full s3 key of message to get from s3
     * @param s3VersionId   s3 version id of message object to get from s3
     * @param messageLogger the logger from message being processed
     * @return json string of object retrieved from s3
     */
    public Single<Message> getAndDecodeS3File(String s3MessageKey, String s3VersionId,
                                              ContextLogger messageLogger) {
        return getMPFMessageFromS3(s3MessageKey, s3VersionId, messageLogger)
                .map(responseString ->
                        com.tracelink.dnp.utils.parser.Json.IMPL.decodeValueRelaxed(responseString, Message.class)
                                .orElseThrow(ex -> new DecodeException("Failed to decode s3 file to Message class with"
                                        + " key: " + s3MessageKey, ex)))
                .map(message -> message.withS3VersionId(s3VersionId));
    }

    /**
     * Retrieve a Transaction Workflow Object from s3. Will swallow any errors and return an empty Maybe.
     *
     * @param message   Message with associated transactionObjectId
     * @param appName   App Name
     * @return  Maybe of JsonObject
     */
    public Maybe<JsonObject> getTransactionWorkflowObject(Message message, String appName) {
        return mpfs3Client.getTransactionWorkflowObject(message.getTransactionObjectId(),
                        message.getContext().getHeaders().getDataspace(),
                        appName,
                        message.getContext().getPublishingOwnerId())
                .map(response -> S3Utils.convertGetResponseToJsonObject(contextLogger, response))
                .flatMapMaybe(Maybe::just)
                .onErrorResumeNext(err -> {
                    contextLogger.error("Error retrieving transactionWorkflowObject with transactionObjectId: "
                            + generateTransactionWorkflowObjectId(message, appName), err);
                    return Maybe.empty();
                });
    }

    /**
     * Save a Transaction Workflow Object to s3. Will swallow any errors and return a completable.
     *
     * @param message           Message with associated transactionObjectId
     * @param appName           App Name
     * @param workflowObject    Object to save
     * @return  Completable
     */
    public Completable saveTransactionWorkflowObject(Message message, String appName, JsonObject workflowObject) {
        String processNetwork = message.getContext().getHeaders().getProcessNetworkId();
        Map<String, String> metadata = S3Utils.transformMetadata(contextLogger,
                S3Utils.extractMetadataFromJsonObject(workflowObject),
                new AtomicBoolean(StringUtils.isNotEmpty(processNetwork)),
                new AtomicBoolean(true),
                new AtomicBoolean(true),
                workflowObject, workflowObject, true,
                message.getTransactionObjectId(),
                workflowObject.getString(JsonAttributes.OWNER_ID),
                workflowObject.getString(JsonAttributes.CONTEXTUAL_OWNER_ID),
                processNetwork,
                workflowObject.getString(JsonAttributes.LAST_UPDATED_BY_USER_ID),
                workflowObject.getString(JsonAttributes.LAST_UPDATED_BY_AGENT_ID));
        // TL-86728: agentId param used by WV S3 client to populate `createdByAgentId` and `lastUpdatedByAgentId` fields
        return workflowObject.toBytes().toSingle()
                .flatMapCompletable(bytes -> putTransactionObjectAsBytes(
                        generateTransactionWorkflowObjectId(message, appName), bytes, S3TypeEnum.STATIC, metadata))
                .onErrorResumeNext(err -> {
                    contextLogger.error("Error encountered saving transaction workflow object with "
                            + "transactionObjectId: "
                            + generateTransactionWorkflowObjectId(message, appName));
                    return Completable.complete();
                });
    }

    /**
     * Saves the given MPF V2 Message to s3 static bucket using mpf s3 client and updates message with new version id.
     *
     * @param message      message to store in s3
     * @param s3MessageKey file key where message will be stored in s3
     * @return full s3 key and version id of the object that was stored
     */
    public Single<String> saveMPFMessageToS3(Message message, String s3MessageKey) {
        return saveMPFMessageToS3(message, s3MessageKey, S3TypeEnum.STATIC);
    }

    /**
     * Saves the given MPF V2 Message to s3 using mpf s3 client and updates the message with new version id.
     *
     * @param message      message to store in s3
     * @param s3MessageKey file key where message will be stored in s3
     * @param s3TypeEnum   type of bucket where message will be stored
     * @return full s3 key of the object that was stored
     */
    private Single<String> saveMPFMessageToS3(Message message, String s3MessageKey,
                                              S3TypeEnum s3TypeEnum) {
        contextLogger.debug(() -> "saveMPFMessageToS3() key: " + s3MessageKey);
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> com.tracelink.dnp.utils.parser.Json.encode(message).toSingle()
                        .flatMap(messagePayloadJson ->
                                mpfs3Client.putObjectAsBytes(s3MessageKey, messagePayloadJson.getBytes(), s3TypeEnum))
                        .doOnEvent((resp, ex) -> sample.stop(s3WriteMetricTimer)))
                .map(resp -> {
                    message.setS3VersionId(resp.versionId());
                    return s3MessageKey;
                });
    }

    /**
     * Saves the given MPF V2 Message to s3 transfer bucket using mpf s3 client and updates message with new version id.
     *
     * @param message message to store in s3 transfer bucket
     * @return full s3 key of the object that was stored
     */
    public Single<String> saveMPFMessageToTransferS3(Message message) {
        return saveMPFMessageToS3(message, MessageKeyUtils.createS3TransferMessageKeyForSelf(message),
                S3TypeEnum.TRANSFER);
    }

    /**
     * For a given list of presignedUrls, copy each to MPF S3 locations and return an updated payload string.
     * Delays errors so that all s3 copies complete and http response bodies are read so that no HttpClient threads leak
     *
     * @param sourcePresignedUrlFieldNames Field names containing presigned urls to copy
     * @param payload                      Message payload to update with destination MPF S3 locations
     * @param payloadSchemaName            Payload schema name of payload to update
     * @param message                      message to udpate
     * @param logger                       ContextLogger
     * @return Completable
     */
    public Completable copyPresignedUrlsToMPFS3Location(List<String> sourcePresignedUrlFieldNames,
                                                        Map<String, Object> payload,
                                                        String payloadSchemaName,
                                                        Message message, ContextLogger logger) {
        return Single.fromCallable(Timer::start)
                .flatMapCompletable(sample -> Observable.fromIterable(sourcePresignedUrlFieldNames)
                        .flatMapCompletable(sourcePresignedUrlFieldName ->
                                copyPresignedUrlToMPFS3LocationIfNeeded(sourcePresignedUrlFieldName, payload,
                                        payloadSchemaName, message, logger), true)
                        .doOnEvent((resp) -> sample.stop(s3CopyPayloadTimer)));
    }

    /**
     * Copy a presignedUrl to its MPF S3 location and update the payload's presigned url field with the new location
     * If the presignedUrl already exists in an MPF S3 location, the URI will be parsed from the URL and used.
     *
     * @param sourcePresignedUrlFieldPath Field name containing presigned url to copy
     * @param payload                     Message payload to update with destination MPF S3 location
     * @param payloadSchemaName           Payload schema name of payload to update
     * @param message                     message to update
     * @param logger                      ContextLogger
     * @return Completable
     */
    private Completable copyPresignedUrlToMPFS3LocationIfNeeded(String sourcePresignedUrlFieldPath,
                                                                Map<String, Object> payload,
                                                                String payloadSchemaName, Message message,
                                                                ContextLogger logger) {
        return Single.fromCallable(() -> Arrays.stream(sourcePresignedUrlFieldPath
                        .split(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR))).collect(Collectors.toList()))
                .flatMapCompletable(fields -> copyUrlFileAndReplaceWithUri(fields, sourcePresignedUrlFieldPath, payload,
                        -1, message, logger))
                .doOnError(err -> logger.error(String.format(PRESIGNED_URL_COPY_FAILED, sourcePresignedUrlFieldPath,
                                payloadSchemaName), err));
    }

    /**
     * Recursively traverse the payload object to determine  if a pre-signed URL field contains URL(s). If a URL,
     * is found, check if the object is currently in MPF's s3 location. If the file is not in MPF's s3, copy the file
     * into MPF's static s3 location. If the message is multi-region, also copy the file into MPF's transfer s3 location
     *
     * @param fieldNames     List of field names representing the path to the field within the payload structure
     *                       (e.g.field with structure {'data': {'nestedObject': {'fieldA': 'pre-signedUrl}}}
     *                       would be represented [data,nestedObject,fieldA]
     * @param fieldPathKey   String representation of the fields path to the fields in the payload structure
     * @param payload        Payload to examine for pre-signed URL fields
     * @param index          Index in array if field is contained in an array, else -1
     * @param message        Message to copy urls for
     * @param logger         ContextLogger
     * @return Completable
     */
    private Completable copyUrlFileAndReplaceWithUri(List<String> fieldNames, String fieldPathKey,
                                                     Map<String, Object> payload, int index, Message message,
                                                     ContextLogger logger) {
        return Single.fromCallable(fieldNames::isEmpty)
                .flatMapCompletable(isEmpty -> {
                    if (!isEmpty) {
                        Object currentFieldValue = payload.get(fieldNames.get(0));
                        if (currentFieldValue instanceof String) {
                            return updateToUriAndCopyFileIfNeeded(fieldNames, fieldPathKey, payload, index, logger,
                                    String.valueOf(currentFieldValue), message);
                        } else {
                            return traverseToFindUrl(fieldNames, fieldPathKey, index, logger, currentFieldValue,
                                    message);
                        }
                    } else {
                        //No fields to copy
                        return Completable.complete();
                    }
                });
    }

    /**
     * Traverse a payload field on the payload.
     *
     * @param fieldNames        List of field names representing the path to the field within the payload structure
     * @param fieldPathKey      String representation of the fields path to the fields in the payload structure
     * @param index             Index in array if field is contained in an array, else -1
     * @param logger            ContextLogger
     * @param currentFieldValue Object representing current field inside the array
     * @return Completable
     */
    private Completable traverseToFindUrl(List<String> fieldNames, String fieldPathKey, int index,
                                          ContextLogger logger, Object currentFieldValue, Message message) {
        if (currentFieldValue != null && fieldNames.size() > 1) {
            // Further traversing needed
            String previousField = fieldNames.remove(0);
            if (currentFieldValue instanceof ArrayList) {
                return handleArrayField(fieldNames, fieldPathKey, index, logger,
                        (ArrayList<Object>) currentFieldValue, previousField, message);
            } else {
                logger.debug(() -> "URL not found at level [" + previousField
                        + "] Traversing to next level [" + fieldNames.get(0) + "]");
                return copyUrlFileAndReplaceWithUri(fieldNames, fieldPathKey,
                        (Map<String, Object>) currentFieldValue, -1, message, logger);
            }
        } else {
            // field was null, return empty
            logger.debug(() -> "Field: [" + fieldPathKey + "] is null, ignoring");
            return Completable.complete();
        }
    }

    /**
     * Handle an array field by traversing the field path for every member in the array. If the array is nested in
     * another array. Mark the current index in the array on the field path.
     *
     * @param fieldNames        List of field names representing the path to the field within the payload structure
     * @param fieldPathKey      String representation of the fields path to the fields in the payload structure
     * @param index             Index in array if field is contained in an array, else -1
     * @param logger            ContextLogger
     * @param currentFieldValue Object representing current field which is an array
     * @param arrayFieldName    Name of field which is an array
     * @param message           Message
     * @return Completable
     */
    private Completable handleArrayField(List<String> fieldNames, String fieldPathKey, int index, ContextLogger logger,
                                         ArrayList<Object> currentFieldValue, String arrayFieldName, Message message) {
        logger.debug(() -> "Found array at field: " + arrayFieldName);
        String updatedFieldPath = index > -1
                ? updateFieldPathForIndex(fieldNames, fieldPathKey, index)
                : fieldPathKey;
        return traverseArrayToReplaceWithUri(fieldNames, updatedFieldPath, currentFieldValue, logger, message);
    }

    /**
     * Update the field path for a field contained in multiple arrays. Sets the index in the field path of the top
     * level array.
     *
     * @param fieldNames        List of field names representing the path to the field within the payload structure
     * @param fieldPathKey      String representation of the fields path to the fields in the payload structure
     * @param index             Index in array if field is contained in an array, else -1
     * @return Unchanged field path if the field is not in a nested array, else updated field path containing index
     *         in top level array.
     */
    private static String updateFieldPathForIndex(List<String> fieldNames, String fieldPathKey, int index) {
        int indexToReplace = fieldNames.size() + 1;
        List<String> splitFields = new ArrayList<>(Arrays.asList(fieldPathKey.split("\\|")));
        String updatedFieldKey = splitFields.get(indexToReplace) + "[" + index + "]";
        splitFields.remove(indexToReplace);
        splitFields.add(indexToReplace, updatedFieldKey);
        return String.join(MPFPayloadScanner.CLASS_SEPARATOR, splitFields);
    }

    /**
     * Once a pre-signed URL field is found, replace it with MPF S3 URI if it is not already in MPF's S3.
     *
     * @param fieldNames        List of field names representing the path to the field within the payload structure
     * @param fieldPathKey      String representation of the fields path to the fields in the payload structure
     * @param payload           Payload to update field on
     * @param index             Index in array if field is contained in an array, else -1
     * @param logger            ContextLogger
     * @param currentFieldValue Current string field value
     * @param message           Message
     * @return Completable
     */
    private Completable updateToUriAndCopyFileIfNeeded(List<String> fieldNames, String fieldPathKey,
                                                       Map<String, Object> payload, int index, ContextLogger logger,
                                                       String currentFieldValue, Message message) {
        return MultiRegionMessageUtils.getCurrentTLRegion(logger)
                .map(currentRegion -> MultiRegionMessageUtils.isOutgoingMessageMultiRegion(message,
                        currentRegion.orElse(message.getOriginatingTLRegion())))
                .flatMapCompletable(isMultiRegion -> Single.fromCallable(() -> getURIPathFromURL(currentFieldValue))
                        .flatMapCompletable(uri -> {
                            boolean isUri = !isUrl(currentFieldValue);
                            boolean isMpfS3Location = isMPFS3Location(uri);
                            boolean isLegacyS3Location = isLegacyStaticMpfS3Location(uri);
                            if (!isUri
                                    && ((!isMpfS3Location && !isLegacyS3Location)
                                        || isTransferUrl(currentFieldValue))) {
                                // Copy non-MPF static URLs to MPF S3 locations
                                return copyPreSignedUrlFile(fieldNames, fieldPathKey, payload,
                                        MessageKeyUtils.determineS3MessageKey(message), index,
                                        logger, message, currentFieldValue, isMultiRegion);
                            } else if (isMpfS3Location || isLegacyS3Location) {
                                // Replace MPF-static URLs with URIs, copy to transfer if multi-region,
                                // and update message size
                                return updateMPFLocationToUriAndCopyFileIfNeeded(fieldNames,
                                        getFileName(fieldPathKey, index), fieldPathKey, payload, logger, uri,
                                        message, isMultiRegion);
                            } else {
                                // Fail if pre-signed url field value is not a URL and not an MPF S3 URI
                                return Completable.error(new MPFBadRequestException(String.format("Pre-signed url field"
                                                + " %s does not contain a valid url for message with id %s.",
                                        fieldPathKey, message.getMessageProcessingId())));
                            }
                        })
                        .onErrorResumeNext(err -> {
                            if (message.getMessageClass().equals(MPFMessageClass.ERROR_RESPONSE)
                                    || (!message.getDestinationTLRegion().equals(message.getOriginatingTLRegion())
                                    && RequestMessageUtils.isResponseOrErrorMessageClass(message.getMessageClass()))) {
                                String errorMessage = String.format(PRESIGNED_URL_COPY_WARN, fieldPathKey);
                                logger.warn(errorMessage, err);
                                return Completable.complete();
                            } else {
                                return Completable.error(err);
                            }
                        }));
    }

    /**
     * Copy pre-signed URL file referenced on payload to MPF's static s3 location, and if the message is multi-region,
     * also copy to MPF's transfer s3 location. Also, update the totalMessage size based on the content length of the
     * copied file.
     *
     * The payload field is updated with the new S3 URI only after the copy operation succeeds. If the copy fails
     * (including partial failure in multi-region), the original payload value is left unchanged.
     *
     * @param fieldNames    List of field hierarchy to pre-signed URL field
     * @param fieldPathKey  String field path key to pre-signed URL field
     * @param payload       Payload to extract URL from and replace with URI
     * @param messageKey    Message s3 key
     * @param index         Index in array if field is contained in an array, else -1
     * @param logger        Context Logger
     * @param message       Message to copy pre-signed URL files for
     * @param presSignedUrl Pre-signed URL extracted from field
     * @param isMultiRegion true if multiregion, false otherwise.
     * @return Completable
     */
    private Completable copyPreSignedUrlFile(List<String> fieldNames, String fieldPathKey, Map<String, Object> payload,
                                             String messageKey, int index, ContextLogger logger, Message message,
                                             String presSignedUrl, boolean isMultiRegion) {
        String fileName = getFileName(fieldPathKey, index);
        String localKey = generateDestinationS3KeyForPresignedUrl(fileName, messageKey, message);
        String finalKey = isMultiRegion ? generateDestinationS3KeyForPresignedUrl(fileName,
                MessageKeyUtils.createS3TransferMessageKeyForSelf(message), message)
                : localKey;
        logger.debug(() -> "Replacing pre-signed URL for field: ["
                + fieldNames.get(0) + "] with URI: " + finalKey);
        //payload.put(fieldNames.get(0), finalKey);

        return isMultiRegion ? Single.fromCallable(Timer::start).flatMapCompletable(sample ->
                mpfs3Client.copyPresignedUrl(presSignedUrl, localKey, message.getContext().getPublishingOwnerId())
                        .doOnEvent((resp, ex) -> sample.stop(multiRegionStaticCopyTimer))
                        .doOnSuccess(contentLength -> {
                            logCopySuccess(fieldPathKey, message.getS3MessageKey(), false, localKey,
                                    contentLength, logger);
                            logger.debug("Increasing total message size from {} by {} for multi-region message {}",
                                    message.getTotalMessageSize(), contentLength, message.getS3MessageKey());
                            message.increaseTotalMessageSize(contentLength);
                        })
                        .flatMapCompletable(contentLength -> Single.fromCallable(Timer::start)
                                .flatMapCompletable(transferSample -> mpfs3Client.copyObjectFromUri(S3TypeEnum.STATIC,
                                        localKey, S3TypeEnum.TRANSFER, finalKey, contextLogger)
                                        .doOnEvent((resp, ex) -> transferSample.stop(multiRegionTransferCopyTimer))
                                        .doOnSuccess(cl -> {
                                            logCopySuccess(fieldPathKey, message.getS3MessageKey(), true, finalKey,
                                                    contentLength, logger);
                                            payload.put(fieldNames.get(0), finalKey);
                                        })
                                        .ignoreElement())))
                : mpfs3Client.copyPresignedUrl(presSignedUrl, localKey, message.getContext().getPublishingOwnerId())
                .doOnSuccess(contentLength -> {
                    logCopySuccess(fieldPathKey, message.getS3MessageKey(), false, localKey,
                            contentLength, logger);
                    logger.debug("Increasing total message size from {} by {} for message {}",
                            message.getTotalMessageSize(), contentLength, message.getS3MessageKey());
                    message.increaseTotalMessageSize(contentLength);

                    payload.put(fieldNames.get(0), finalKey);
                }).ignoreElement();
    }

    /**
     * Print success log for copy operation.
     *
     * @param fieldPath             Path to the field in the payload
     * @param s3MessageKey          s3 key of message
     * @param isMultiRegion         indicate if the copy was to the static or transfer bucket
     * @param uri                   URI file was saved at
     * @param contentLength         Content length of file
     * @param logger                Context Logger
     */
    private void logCopySuccess(String fieldPath, String s3MessageKey, boolean isMultiRegion, String uri,
                                long contentLength, ContextLogger logger) {
        logger.debug(() -> String.format("Successfully copied file at path %s for message with message key %s "
                        + " and URI: %s and contentLength: %s to the %s bucket",
                fieldPath, s3MessageKey, uri, contentLength, isMultiRegion ? "TRANSFER" : "STATIC"));
    }

    /**
     * For MPF S3 locations, update the field with the URI and copy static files to transfer for multi-region messages
     *
     * @param fieldNames             List of field names representing the path to the field within the payload structure
     * @param fileName               Target file name for copied files
     * @param fieldPathkey           String representation of the fields path to the fields in the payload structure
     * @param payload                Payload to update field on
     * @param logger                 Context logger
     * @param uri                    URI for MPF S3 location to set on payload
     * @param message                Message with payload to update
     * @param isCopyNeededToTransfer True, if need to copy to transfer. False, if only need to update payload.
     * @return Completable
     */
    private Completable updateMPFLocationToUriAndCopyFileIfNeeded(List<String> fieldNames, String fileName,
                                                                  String fieldPathkey, Map<String, Object> payload,
                                                                  ContextLogger logger,
                                                                  String uri, Message message,
                                                                  boolean isCopyNeededToTransfer) {
        return Single.fromCallable(() -> isCopyNeededToTransfer)
                .flatMapCompletable(isCopyNeeded -> {
                    if (isCopyNeeded) {
                        return mpfs3Client.doesObjectExistInTransfer(uri, logger)
                                .flatMapCompletable(isInTransfer -> {
                                    if (isInTransfer) {
                                        return Completable.complete();
                                    } else {
                                        return copyToTransferBucket(fieldNames, fileName, fieldPathkey, payload,
                                                logger, uri, message);
                                    }
                                });
                    } else {
                        return replaceUrlWithUri(fieldNames, payload, logger, message, uri);
                    }
                });
    }

    /**
     * Copy file that already exists in the static bucket into the transfer bucket for multi-region.
     *
     * @param fieldNames             List of field names representing the path to the field within the payload structure
     * @param fileName               Target file name for copied files
     * @param fieldPathKey           String representation of the fields path to the fields in the payload structure
     * @param payload                Payload to update field on
     * @param logger                 Context logger
     * @param uri                    URI for MPF S3 location to set on payload
     * @param message                Message with payload to update
     * @return Completable
     */
    private Completable copyToTransferBucket(List<String> fieldNames, String fileName, String fieldPathKey,
                                                    Map<String, Object> payload, ContextLogger logger, String uri,
                                                    Message message) {
        logger.debug(() -> "Pre-signed URL for field: [" + fieldNames.get(0)
                + "] is already in MPF's STATIC s3, but the message is multi region, so the"
                + " file will be copied into the TRANSFER bucket");
        String finalKey = generateDestinationS3KeyForPresignedUrl(fileName,
                MessageKeyUtils.createS3TransferMessageKeyForSelf(message), message);
        Timer.Sample sample = Timer.start();
        return mpfs3Client.copyObjectFromUriAndGetContentLength(S3TypeEnum.STATIC, uri, S3TypeEnum.TRANSFER, finalKey)
                .doOnEvent((ign, ex) -> sample.stop(multiRegionTransferCopyTimer))
                .doOnSuccess(contentLength -> {
                    logCopySuccess(fieldPathKey, message.getS3MessageKey(), true, finalKey,
                            contentLength, logger);
                    message.increaseTotalMessageSize(contentLength);
                    payload.put(fieldNames.get(0), finalKey);
                }).ignoreElement();
    }

    /**
     * Replace the URL with a URI for a file already in MPF's S3.
     *
     * @param fieldNames List of String fields representing hierarchy in the payload
     * @param payload    Payload to replace URL on
     * @param logger     Context Logger
     * @param uri        URI to replace URL with
     * @param message    message to update
     */
    private Completable replaceUrlWithUri(List<String> fieldNames, Map<String, Object> payload, ContextLogger logger,
                                   Message message, String uri) {
        logger.debug(() -> "Pre-signed URL for field: [" + fieldNames.get(0)
                + "] is already in MPF's s3. Replacing with URI: " + uri);
        payload.put(fieldNames.get(0), uri);
        return mpfs3Client.getObjectAttributes(uri, S3TypeEnum.STATIC)
                .flatMapCompletable(attrResp -> {
                    message.increaseTotalMessageSize(attrResp.objectSize() == null ? 0L : attrResp.objectSize());
                    return Completable.complete();
                });
    }

    /**
     * Get the file name that will be used as a suffix for the s3 URI.
     *
     * @param fieldPathKey  Path to the field in the payload
     * @param index         Index of current place in array field on a payload
     * @return String file name
     */
    private static String getFileName(String fieldPathKey, int index) {
        return index > -1
                ? fieldPathKey + "[" + index + "]"
                : fieldPathKey;
    }

    /**
     * Traverse an array element found in the payload. Creates a temp field names list for each array member.
     * Delays errors so that all s3 copies complete and http response bodies are read so that no HttpClient threads leak
     *
     * @param fieldNames     List of field names representing the path to the field within the payload structure
     * @param fieldPathKey   String representation of the fields path to the fields in the payload structure
     * @param fieldArray     Payload field that is an array
     * @param logger         ContextLogger
     * @param message        Message
     * @return Completable
     */
    private Completable traverseArrayToReplaceWithUri(List<String> fieldNames, String fieldPathKey,
                                                      ArrayList<Object> fieldArray, ContextLogger logger,
                                                      Message message) {
        AtomicInteger arrayIndex = new AtomicInteger(0);
        return Observable.fromIterable(fieldArray).flatMapCompletable(currentField -> {
            if (currentField instanceof Map) {
                List<String> tempFieldNames = new ArrayList<>(fieldNames);
                return copyUrlFileAndReplaceWithUri(tempFieldNames, fieldPathKey, (Map<String, Object>) currentField,
                        arrayIndex.getAndIncrement(), message, logger);
            } else {
                return Completable.complete();
            }
        }, true);
    }

    /**
     * Recursively traverse the payload to find any URL values. If found, generate a pre-signed URL and replace the
     * URI value.
     *
     * @param fieldNames        List of field names representing the path to the field within the payload structure
     *                          (e.g.field with structure {'data': {'nestedObject': {'fieldA': 'pre-signedUrl}}}
     *                          would be represented [data,nestedObject,fieldA]
     * @param payload           Payload to examine for pre-signed URL fields containing URIs
     * @param payloadSchemaName Schema name of payload object
     * @param isMultiRegion     Indicates if the message is multi region
     * @return Completable
     */
    private Completable generatePreSignedUrlAndReplaceUri(List<String> fieldNames, Map<String, Object> payload,
                                                          String payloadSchemaName,
                                                          boolean isMultiRegion) {
        return Single.fromCallable(fieldNames::isEmpty)
                .flatMapCompletable(isEmpty -> {
                    if (!isEmpty) {
                        Object currentField = payload.get(fieldNames.get(0));
                        if (currentField instanceof String) {
                            String currentUrlFieldValue = String.valueOf(currentField);
                            String currentUri = getURIPathFromURL(currentUrlFieldValue);
                            if (isMPFS3Location(currentUri) || isLegacyMpfS3Location(currentUri)) {
                                return generatePreSignedUrlAndUpdatePayloadField(fieldNames, payload,
                                        payloadSchemaName, currentUri, isMultiRegion);
                            } else {
                                contextLogger.debug(() -> "Field: ["
                                        + fieldNames.get(0)
                                        + "] found, but does not contain MPF S3 URI, ignoring.");
                                return Completable.complete();
                            }
                        } else {
                            // Not string, check if further traversing is needed
                            if (currentField != null && fieldNames.size() > 1) {
                                // Further traversing needed
                                contextLogger.debug(() -> "URI not found at level [" + fieldNames.get(0)
                                        + "] Traversing to next level [" + fieldNames.get(1) + "]");
                                fieldNames.remove(0);
                                if (currentField instanceof ArrayList) {
                                    return traverseArrayToReplaceWithUrl(fieldNames, (ArrayList<Object>) currentField,
                                            payloadSchemaName, isMultiRegion);
                                } else {
                                    return generatePreSignedUrlAndReplaceUri(fieldNames,
                                            (Map<String, Object>) currentField, payloadSchemaName,
                                            isMultiRegion);
                                }
                            } else {
                                // field was null, return empty
                                contextLogger.debug(() -> "Field: [" + fieldNames.get(0) + "] is null, ignoring");
                                return Completable.complete();
                            }
                        }
                    } else {
                        //No fields to copy
                        return Completable.complete();
                    }
                });
    }

    /**
     * Once a URL field is found with an MPF S3 location, generate a pre-signed URL and replace the
     * URI value. If a URL value is found instead of a URI, extract the URI and generate a pre-signed URL for it.
     *
     * @param fieldNames           List of field names representing the path to the field within the payload structure
     *                             (e.g.field with structure {'data': {'nestedObject': {'fieldA': 'pre-signedUrl}}}
     *                             would be represented [data,nestedObject,fieldA]
     * @param payload              Payload to examine for pre-signed URL fields containing URIs
     * @param payloadSchemaName    Schema name of payload object
     * @param currentUrlFieldValue Current pre-signed url field value being processed
     * @param isMultiRegion        Indicates whether the message is multi-region and hence files must be copied to the
     *                             transfer bucket
     * @return Completable
     */
    private Completable generatePreSignedUrlAndUpdatePayloadField(List<String> fieldNames, Map<String, Object> payload,
                                                                  String payloadSchemaName, String currentUrlFieldValue,
                                                                  boolean isMultiRegion) {
        return (isMultiRegion
                ? generatePresignedUrlTransfer(payloadSchemaName, currentUrlFieldValue)
                : generatePresignedUrl(payloadSchemaName, currentUrlFieldValue))
                .flatMapCompletable(presignedUrl -> {
                    payload.put(fieldNames.get(0), presignedUrl);
                    return Completable.complete();
                });
    }

    /**
     * Generate pre-signed URL for the transfer bucket
     *
     * @param payloadSchemaName    Schema name of payload object
     * @param currentUrlFieldValue Current pre-signed url field value being processed
     * @return Single of pre-signed URL string
     */
    private Single<String> generatePresignedUrlTransfer(String payloadSchemaName, String currentUrlFieldValue) {
        contextLogger.debug(() -> "Generating pre-signed URL for field: ["
                + currentUrlFieldValue + "] and payload: " + payloadSchemaName + " in MPF Transfer");
        return mpfs3Client.generatePresignedUrlTransfer(currentUrlFieldValue, contextLogger);
    }

    /**
     * Generate pre-signed url for given s3 file.
     *
     * @param sourceS3Key S3 location to generate pre-signedurl for.
     * @return Generated pre-signed url.
     */
    public Single<String> generatePresignedUrlTransfer(String sourceS3Key) {
        return mpfs3Client.generatePresignedUrlTransfer(sourceS3Key, contextLogger);
    }

    /**
     * Generate pre-signed URL for the static bucket
     *
     * @param payloadSchemaName    Schema name of payload object
     * @param currentUrlFieldValue Current pre-signed url field value being processed
     * @return Single of pre-signed URL string
     */
    private Single<String> generatePresignedUrl(String payloadSchemaName, String currentUrlFieldValue) {
        contextLogger.debug(() -> "Generating pre-signed URL for field: ["
                + currentUrlFieldValue + "] and payload: " + payloadSchemaName + " in MPF Static");
        return mpfs3Client.generatePresignedUrl(currentUrlFieldValue, contextLogger);
    }

    /**
     * Traverse an array field on the payload to generate pre-signed URLs and replace the URI values.
     * Delays errors to avoid interrupting any s3 operations.
     *
     * @param fieldNames        List of field names representing the path to the field within the payload structure
     * @param fieldArray        Field on payload that is an array
     * @param payloadSchemaName Payload schema name
     * @param isMultiRegion     Indicates if the message is multi-region
     * @return Completable
     */
    private Completable traverseArrayToReplaceWithUrl(List<String> fieldNames, ArrayList<Object> fieldArray,
                                                      String payloadSchemaName,
                                                      boolean isMultiRegion) {
        return Observable.fromIterable(fieldArray).flatMapCompletable(currentField -> {
            if (currentField instanceof Map) {
                List<String> tempFieldNames = new ArrayList<>(fieldNames);
                return generatePreSignedUrlAndReplaceUri(tempFieldNames, (Map<String, Object>) currentField,
                        payloadSchemaName, isMultiRegion);
            } else {
                return Completable.complete();
            }
        }, true);
    }

    /**
     * Determine if given path is a url.
     *
     * @param path Path to check if it is a url.
     * @return True if given string is a url, false otherwise.
     */
    public boolean isUrl(String path) {
        return Try.ofNullable(path)
                .mapTry(URL::new)
                .mapTry(url -> url.toURI())
                .map(ign -> true)
                .orElse(false);
    }

    /**
     * Examine URL host to determine if the object is in the transfer bucket.
     *
     * @param presignedUrl Pre-signed URL to check
     * @return true, it the URL points to the transfer bucket, else false
     */
    private static boolean isTransferUrl(String presignedUrl) {
        return Try.ofNullable(presignedUrl)
                .mapTry(URL::new)
                .map(url -> url.getHost().contains("transfer"))
                .orElse(true);
    }


    /**
     * Get URI for a given pre-signed URL. If not given a pre-signed URL, treat as a URI
     * *
     * @param presignedUrl Pre-signed URL to get the URI for.
     * @return URI for object referenced by URL.
     */
    private String getURIPathFromURL(String presignedUrl) {
        return Try.ofNullable(presignedUrl)
                .mapTry(URL::new)
                // strip leading '/' from path
                .mapTry(url -> url.toURI().getPath().substring(1))
                .orElse(() -> Try.success(presignedUrl)
                        .mapTry(url -> new URI(url))
                        .map(URI::getPath))
                .orElse(presignedUrl);
    }

    /**
     * Check if given uri is present in the expected MPF S3 location based on the url's uri and host
     *
     * @param uri         URI to check
     * @return true if uri exists in an MPF S3 location. Single of false otherwise.
     */
    public Boolean isMPFS3Location(String uri) {
        return MPFS3PATHPATTERN.matcher(uri).find();
    }

    /**
     * Check if the URI represents a file in the static or transfer bucket legacy format.
     *
     * @param uri URI to check
     * @return true if the uri exists in mpf static bucket in the legacy format, else false
     */
    public static Boolean isLegacyMpfS3Location(String uri) {
        return MPFLEGACYS3PATHPATTERN.matcher(uri).find();
    }

    /**
     * Check if the URI represents a file in the static bucket legacy format.
     *
     * @param uri URI to check
     * @return true if the uri exists in mpf static bucket in the legacy format, else false
     */
    public Boolean isLegacyStaticMpfS3Location(String uri) {
        return MPFLEGACYS3STATICPATHPATTERN.matcher(uri).find();
    }

    /**
     * Generate the S3 key of the destination file for copying the presigned url.
     *
     * @param presignedUrlFieldName Field name containing a presigned url. Fields separated by "|"
     * @param s3MessageKey          S3 key of message to associate presigned url with. Will prefix destination s3 file.
     * @param message               Message to copy files for
     * @return S3 key of copy destination for the presignedUrl with the given field name.
     */
    public static String generateDestinationS3KeyForPresignedUrl(String presignedUrlFieldName,
                                                                 String s3MessageKey,
                                                                 Message message) {
        boolean isResponse = RequestMessageUtils.isResponseOrErrorMessageClass(message.getMessageClass());
        return String.format("%s-%s%s", s3MessageKey, isResponse ? "response-" : "", presignedUrlFieldName
                .replaceAll(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR), S3_CLASS_SEPARATOR));
    }

    /**
     * For a given list of MPF S3 locations, generate a presigned url for each, and return an updated payload string
     * Delays errors to avoid interrupting any s3 operations.
     *
     * @param sourcePresignedUrlFieldNames Field names containing mpf s3 locations to generate presigned urls for
     * @param payload                      Message payload to update with pre-signed urls
     * @param payloadSchemaName            Payload schema name of payload to update
     * @param isMultiRegion                Indicate if the message is multi-region
     * @return Json encoded payload string updated with the generated presigned urls.
     */
    public Single<String> generatePresignedUrlsFromMPFS3Location(List<String> sourcePresignedUrlFieldNames,
                                                                 Map<String, Object> payload,
                                                                 String payloadSchemaName,
                                                                 boolean isMultiRegion) {
        return Observable.fromIterable(sourcePresignedUrlFieldNames)
                .flatMapCompletable(sourcePresignedUrlFieldName -> generatePresignedUrlFromMPFS3Location(
                        sourcePresignedUrlFieldName, payload, payloadSchemaName, isMultiRegion), true)
                .andThen(Single.defer(() -> Single.just(Json.encode(payload))));
    }

    /**
     * Generate a presignedUrl for a MPF S3 location and update the payload's presigned url field with the new url
     *
     * @param sourcePresignedUrlFieldPath Field name containing presigned url to copy
     * @param payload                     Message payload to update with destination MPF S3 location
     * @param payloadSchemaName           Payload schema name of payload to update
     * @param isMultiRegion               Indicate if the message is multi-region
     * @return Completable
     */
    private Completable generatePresignedUrlFromMPFS3Location(String sourcePresignedUrlFieldPath,
                                                              Map<String, Object> payload, String payloadSchemaName,
                                                              boolean isMultiRegion) {
        return Single.fromCallable(Timer::start)
                .flatMapCompletable(sample ->
                        generatePreSignedUrlAndReplaceUri(Arrays.stream(sourcePresignedUrlFieldPath
                                                .split(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR)))
                                        .collect(Collectors.toList()),
                                payload, payloadSchemaName, isMultiRegion)
                                .doOnEvent(resp -> sample.stop(s3GeneratePresignedUrlTimer)))
                .doOnError(err -> contextLogger.error(String.format(PRESIGNED_URL_GENERATE_FAILED,
                        sourcePresignedUrlFieldPath, payloadSchemaName), err));
    }

    /**
     * Generate the s3 key that a v2 message will reference and be stored at in the static bucket.
     *
     * @param messageProcessingId          Message processing id of message.
     * @param ownerId                      owner id partition where message is stored.
     * @param publishedDate                Date message was published
     * @param dataspace                    dataspace partition where message is stored.
     * @return The s3 key of the message
     */
    public static String generateStaticS3KeyForV2Message(String messageProcessingId, String ownerId,
                                                   String publishedDate, String dataspace) {
        if (MPFConfigRetriever.getInstance().useNewS3Prefix()) {
            return MPFS3Client.generateKeyV2(messageProcessingId, ownerId, dataspace);
        } else {
            return MPFS3Client.generateStaticLegacyKeyV2(messageProcessingId, ownerId, publishedDate, dataspace);
        }
    }

    /**
     * Generate the s3 key that a v2 message will reference and be stored at in the static bucket.
     *
     * @param messageProcessingId          Message processing id of message.
     * @param ownerId                      owner id partition where message is stored.
     * @param messageProcessingStartedTime Timestamp when message was published
     * @param dataspace                    dataspace partition where message is stored.
     * @return The s3 key of the message
     */
    public static String generateStaticS3KeyForV2Message(String messageProcessingId, String ownerId,
                                                         long messageProcessingStartedTime, String dataspace) {
        String date = getDateFromEpochTime(messageProcessingStartedTime);
        return generateStaticS3KeyForV2Message(messageProcessingId, ownerId, date, dataspace);
    }

    /**
     * Generate the s3 key that a v2 message will reference and be stored at in the transfer bucket.
     *
     * @param messageProcessingId          Message processing id of message.
     * @param ownerId                      owner id partition where message is stored.
     * @param publishedDate                Date message was published
     * @param dataspace                    dataspace partition where message is stored.
     * @return The s3 key of the message
     */
    public static String generateTransferS3KeyForV2Message(String messageProcessingId, String ownerId,
                                                         String publishedDate, String dataspace) {
        if (MPFConfigRetriever.getInstance().useNewS3Prefix()) {
            String key = MPFS3Client.generateKeyV2(messageProcessingId, ownerId, dataspace);
            return key;
        } else {
            String key = MPFS3Client.generateTransferLegacyKeyV2(messageProcessingId, ownerId, publishedDate,
                    dataspace);
            return key;
        }
    }

    /**
     * Generate the s3 key that a v2 message will reference and be stored at in the transfer bucket.
     *
     * @param messageProcessingId          Message processing id of message.
     * @param ownerId                      owner id partition where message is stored.
     * @param messageProcessingStartedTime Timestamp when message was published
     * @param dataspace                    dataspace partition where message is stored.
     * @return The s3 key of the message
     */
    public static String generateTransferS3KeyForV2Message(String messageProcessingId, String ownerId,
                                                         long messageProcessingStartedTime, String dataspace) {
        String date = getDateFromEpochTime(messageProcessingStartedTime);
        return generateTransferS3KeyForV2Message(messageProcessingId, ownerId, date, dataspace);
    }

    /**
     * Generate the s3 key that a v2 message will reference and be stored at in the new format in the static bucket
     *
     * @param messageProcessingId          Message processing id of message.
     * @param ownerId                      owner id partition where message is stored.
     * @param dataspace                    dataspace partition where message is stored.
     * @return The s3 key of the message
     */
    public static String generateStaticNewS3KeyForV2Message(String messageProcessingId, String ownerId,
                                                            String dataspace) {
        return MPFS3Client.generateKeyV2(messageProcessingId, ownerId, dataspace);
    }

    /**
     * Generates a legacy s3 key for a v2 message which does not use message id in the prefix. Only used for S3ClientRx.
     *
     * @param keyRelative   Message processing ID
     * @param ownerId       the ownerId of the message
     * @param publishedDate date message was published
     * @param dataspace     datespace
     * @return String key
     */
    public static String generateStaticLegacyS3Key(String keyRelative, String ownerId,
                                                   String publishedDate, String dataspace) {
        return MPFS3Client.generateStaticLegacyKeyV2(keyRelative, ownerId, publishedDate, dataspace);
    }

    /**
     * Get the UTC date in yyyyMMdd format for the given epoch millisecond time.
     *
     * @param epochTime milliseconds from epoch to get date for.
     * @return UTC date for given epoch time.
     */
    public static String getDateFromEpochTime(long epochTime) {
        Date publishedDate = Date.from(Instant.ofEpochMilli(epochTime));
        DateFormat dateFormat = new SimpleDateFormat("yyyyMMdd");
        dateFormat.setTimeZone(TimeZone.getTimeZone(UTC_TIMEZONE_ID));
        return dateFormat.format(publishedDate);
    }

    /**
     * Generate the s3 key for a workflow transaction object.
     *
     * @param message   Message with associated transaction workflow object
     * @param appName   App Name
     * @return Full Key
     */
    private static String generateTransactionWorkflowObjectId(Message message, String appName) {
        return MPFS3Client.generateTransactionWorkflowObjectKey(message.getTransactionObjectId(),
                message.getContext().getHeaders().getDataspace(),
                appName,
                message.getContext().getPublishingOwnerId());
    }

    /**
     * Get the tags associated with an object.
     *
     * @param s3Key         Full S3 Key
     * @param s3TypeEnum    S3 Type
     * @return Single of List of Tags
     */
    public Single<List<Tag>> getObjectTags(String s3Key, S3TypeEnum s3TypeEnum) {
        return mpfs3Client.getObjectTags(s3Key, s3TypeEnum)
                .map(GetObjectTaggingResponse::tagSet);
    }

    /**
     * Add the MPF_MESSAGE_SENT tag to a file. Will overwrite existing tags if present.
     *
     * @param s3Key         File s3 key
     * @param s3TypeEnum    S3 Type
     * @param messageS3Key  S3 Key of message file
     * @return  Completable
     */
    public Completable addMessageSentTag(String s3Key, S3TypeEnum s3TypeEnum, String messageS3Key) {
        return addMessageSentTag(s3Key, s3TypeEnum, messageS3Key, new ArrayList<>());
    }

    /**
     * Add the MPF_MESSAGE_SENT tag to a file. Will append the tag to existing tags.
     *
     * @param s3Key         File s3 key
     * @param s3TypeEnum    S3 Type
     * @param messageS3Key  S3 Key of message file
     * @param existingTags  Existing set of tags
     * @return  Completable
     */
    public Completable addMessageSentTag(String s3Key, S3TypeEnum s3TypeEnum, String messageS3Key,
                                         List<Tag> existingTags) {
        existingTags.add(Tag.builder().key(MPFS3TagFile.MPF_MESSAGE_SENT_TAG).value(messageS3Key).build());
        Tagging tagging = Tagging.builder().tagSet(existingTags).build();
        return mpfs3Client.putObjectTags(s3Key, s3TypeEnum, tagging).ignoreElement();
    }
}
