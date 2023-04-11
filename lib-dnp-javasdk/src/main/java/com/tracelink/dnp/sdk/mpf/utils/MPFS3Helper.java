/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.utils.exceptions.DecodeException;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import java.net.URISyntaxException;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.apache.commons.lang3.StringUtils.isEmpty;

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
    private final Timer getObjectAttributesTimer;
    private final MPFS3Client mpfS3Client;
    static final String PRESIGNED_URL_COPY_FAILED =
            "Failed to copy presignedUrl for field [%s] of payload with schema name %s";
    static final String PRESIGNED_URL_GENERATE_FAILED =
            "Failed to generate presignedUrl for field %s of payload with schema name %s";
    private static final Pattern MPFS3PATHPATTERN = Pattern.compile("^(static/|transfer/).+/mpf-system/\\d{8}/.+/.+",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern MPFS3TRANSFERPATTERN = Pattern.compile("^(transfer/).+/mpf-system/\\d{8}/.+/.+",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern MPFS3STATICPATHPATTERN = Pattern.compile("^(static/).+/mpf-system/\\d{8}/.+/.+",
            Pattern.CASE_INSENSITIVE);

    /**
     * Parameterized Constructor.
     *
     * @param contextLogger the context logger.
     * @param moduleContext the moduleContext.
     * @param vertx         the vertx instance
     */
    public MPFS3Helper(ContextLogger contextLogger, ModuleContext moduleContext, Vertx vertx) {
        this.contextLogger = contextLogger;
        this.mpfS3Client = new MPFS3Client(contextLogger, moduleContext);

        //Metrics
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        s3ReadMetricTimer = metricRegistry.timer(MPFKafkaConsumer.class, "s3.read.request.latency");
        s3WriteMetricTimer = metricRegistry.timer(MPFKafkaConsumer.class, "s3.write.request.latency");
        s3CopyPayloadTimer = metricRegistry.timer(this.getClass(), "s3.payload.copy");
        s3GeneratePresignedUrlTimer = metricRegistry.timer(this.getClass(), "s3.generatePresignedUrl");
        getObjectAttributesTimer = metricRegistry.timer(this.getClass(), "s3.getObjectAttributes");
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
        return mpfS3Client.putObjectAsBytes(fullKey, bytes, s3TypeEnum).ignoreElement();
    }

    /**
     * Retrieves the MPF V2 Message from s3.
     *
     * @param s3ObjectId                   s3 id of object to get
     * @param ownerId                      owner id of the message
     * @param dataspace                    dataspace of the message
     * @param messageProcessingStartedTime UTC time that message processing was started
     * @return Single of get object response containing json string of object retrieved from s3
     */
    private Single<ResponseBytes<GetObjectResponse>> getMPFMessageFromS3(String s3ObjectId,
                                                                        String ownerId,
                                                                        String dataspace,
                                                                        long messageProcessingStartedTime) {
        return getMPFMessageFromS3(s3ObjectId, ownerId, dataspace, messageProcessingStartedTime, null);
    }

    /**
     * Retrieves the MPF V2 Message from s3.
     *
     * @param s3ObjectId                   s3 id of object to get
     * @param ownerId                      owner id of the message
     * @param dataspace                    dataspace of the message
     * @param messageProcessingStartedTime UTC time that message processing was started
     * @return Single of get object response containing json string of object retrieved from s3
     */
    private Single<ResponseBytes<GetObjectResponse>> getMPFMessageFromS3(String s3ObjectId,
                                                                        String ownerId,
                                                                        String dataspace,
                                                                        long messageProcessingStartedTime,
                                                                         String s3VersionId) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> readV2MessageFromS3(s3ObjectId, ownerId, messageProcessingStartedTime,
                        dataspace, s3VersionId)
                        .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer)));
    }

    /**
     * Retrieves the MPF V2 Message from s3.
     *
     * @param s3ObjectId                   s3 id of object to get
     * @param ownerId                      owner id of the message
     * @param dataspace                    dataspace of the message
     * @param messageProcessingStartedTime UTC time that message processing was started
     * @param s3VersionId                  s3 version id of object to get
     * @param messageLogger                logger from the message being processed
     * @return json string of object retrieved from s3
     */
    private Single<String> getMPFMessageFromS3(String s3ObjectId,
                                              String ownerId,
                                              String dataspace,
                                              long messageProcessingStartedTime,
                                              String s3VersionId,
                                              ContextLogger messageLogger) {
        return getMPFMessageFromS3(s3ObjectId, ownerId, dataspace, messageProcessingStartedTime, s3VersionId)
                .map(responseBytes -> {
                    String responseString = new String(responseBytes.asByteArray());
                    messageLogger.debug(() -> "Response string from s3: " + MessageUtils
                            .censorAuthZToken(responseString));
                    return responseString;
                });
    }

    /**
     * Retrieves the specified version of an MPF V2 Message from s3.
     *
     * @param s3MessageKey  full s3 key of object to get
     * @param s3VersionId   version id of s3 object to get
     * @param messageLogger logger from the message being processed
     * @return json string of object retrieved from s3
     */
    private Single<String> getMPFMessageFromS3(String s3MessageKey,
                                              String s3VersionId,
                                              ContextLogger messageLogger) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> mpfS3Client.readV2MessageFromS3(s3MessageKey, s3VersionId)
                        .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer)))
                .map(responseBytes -> {
                    String responseString = new String(responseBytes.asByteArray());
                    messageLogger.debug(() -> "Response string from s3: " + MessageUtils
                            .censorAuthZToken(responseString));
                    return responseString;
                });
    }

    /**
     * Reads a v2 message file from S3
     *
     * @param keyRelative           the key
     * @param ownerId               the ownerId of the message
     * @param processingStartedTime the UTC date when message processing started for this message.
     * @param dataspace             the dataspace
     * @param versionId             the version id of the message object in s3 to read
     * @return Single of GetObjectResponse
     */
    private Single<ResponseBytes<GetObjectResponse>> readV2MessageFromS3(String keyRelative, String ownerId,
                                                                        long processingStartedTime, String dataspace,
                                                                        String versionId) {
        // handle empty relativeKey, ownerId, or processingStartedTime
        if (isEmpty(keyRelative)) {
            return Single.error(new IllegalArgumentException("keyRelative cannot be empty"));
        }
        if (isEmpty(ownerId)) {
            return Single.error(new IllegalArgumentException("ownerId cannot be empty"));
        }
        if (processingStartedTime < 1) {
            return Single.error(new IllegalArgumentException("processingStartedTime cannot be empty"));
        }
        String fullKey = generateKey(keyRelative, ownerId, processingStartedTime, dataspace, S3TypeEnum.STATIC);
        return mpfS3Client.readV2MessageFromS3(fullKey, versionId);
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
        return mpfS3Client.readV2MessageFromS3Transfer(s3MessageKey)
                .map(responseBytes -> {
                    String responseString = new String(responseBytes.asByteArray());
                    messageLogger.debug(() -> "Response string from s3: " + MessageUtils
                            .censorAuthZToken(responseString));
                    return responseString;
                });
    }

    /**
     * Retrieves the MPF V2 Message from s3 from a stack entry.
     *
     * @param messageStackEntry            Stack entry corresponding to message to get from s3
     * @param updatedMessageContextHeaders Updated headers from current message to use for ownerId/dataspace defaults
     * @param getLatestVersion             False to get the version specified on stack entry. True to get the latest.
     * @param messageLogger                the logger from message being processed
     * @return decoded message object retrieved from s3 updated with the version that was retrieved
     */
    public Single<Message> getAndDecodeS3File(MessageStackEntry messageStackEntry,
                                              HeadersInternalRequestHeaderV2 updatedMessageContextHeaders,
                                              boolean getLatestVersion,
                                              ContextLogger messageLogger) {
        Single<Message> decodedMessage;
        if (getLatestVersion) {
            decodedMessage = getMPFMessageFromS3(messageStackEntry.getMessageProcessingId(),
                    messageStackEntry.getOwnerId(updatedMessageContextHeaders.getContext().getOwnerId()),
                    messageStackEntry.getDataspace(updatedMessageContextHeaders.getDataspace()),
                    messageStackEntry.getMessageProcessingStartedTime())
                    .flatMap(responseBytes -> {
                        String responseString = new String(responseBytes.asByteArray());
                        String versionId = responseBytes.response().versionId();
                        messageLogger.debug(() -> "Response string from s3 for version [" + versionId + "]: "
                                + MessageUtils.censorAuthZToken(responseString));
                        return com.tracelink.dnp.utils.parser.Json.IMPL.decodeValueRelaxed(responseString,
                                        Message.class)
                                .toSingle()
                                .onErrorResumeNext(ex -> Single.error(new DecodeException("Failed to decode s3 file to "
                                        + "Message class with id: " + messageStackEntry.getMessageProcessingId()
                                        + ", time: " + messageStackEntry.getMessageProcessingStartedTime()
                                        + ", and version: " + messageStackEntry.getS3VersionId())))
                                .map(message -> message.withS3VersionId(versionId));
                    });
        } else {
            decodedMessage = getAndDecodeS3File(
                    messageStackEntry.getMessageProcessingId(), messageStackEntry.getMessageProcessingStartedTime(),
                    messageStackEntry.getOwnerId(updatedMessageContextHeaders.getContext().getOwnerId()),
                    messageStackEntry.getDataspace(updatedMessageContextHeaders.getDataspace()),
                    messageStackEntry.getS3VersionId(), messageLogger)
                    .map(message -> message.withS3VersionId(messageStackEntry.getS3VersionId()));
        }
        return decodedMessage;
    }

    /**
     * Retrieves the MPF V2 Message from s3.
     *
     * @param s3ObjectId                   s3 id of object to get
     * @param messageProcessingStartedTime UTC time that message processing was started
     * @param ownerId                      owner id of the message
     * @param dataspace                    dataspace of message to get
     * @param s3VersionId                  s3 version id of object to get
     * @param messageLogger                the logger from message being processed
     * @return decoded message object retrieved from s3
     */
    public Single<Message> getAndDecodeS3File(String s3ObjectId, long messageProcessingStartedTime,
                                              String ownerId, String dataspace, String s3VersionId,
                                              ContextLogger messageLogger) {
        return getMPFMessageFromS3(s3ObjectId, ownerId, dataspace,
                messageProcessingStartedTime, s3VersionId, messageLogger)
                .map(responseString ->
                        com.tracelink.dnp.utils.parser.Json.IMPL.decodeValueRelaxed(responseString, Message.class)
                                .orElseThrow(ex -> new DecodeException("Failed to decode s3 file to Message class with"
                                        + " id: " + s3ObjectId + ", time: " + messageProcessingStartedTime + ", and "
                                        + "version: " + s3VersionId)));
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
        return getAndDecodeS3File(s3MessageKey, null, messageLogger);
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
                                        + " key: " + s3MessageKey)));
    }

    /**
     * Saves the given MPF Message to s3 static bucket using mpf s3 client and updates message with new version id.
     *
     * @param message      message to store in s3
     * @param s3MessageKey file key where message will be stored in s3
     * @return full s3 key and version id of the object that was stored
     */
    public Single<String> saveMPFMessageToS3(Message message, String s3MessageKey) {
        return saveMPFMessageToS3(message, s3MessageKey, S3TypeEnum.STATIC);
    }

    /**
     * Saves the given MPF Message to s3 using mpf s3 client and updates message with new version id.
     *
     * @param message      message to store in s3
     * @param s3MessageKey file key where message will be stored in s3
     * @param s3TypeEnum   S3 bucket to save messsage to
     * @return full s3 key and version id of the object that was stored
     */
    private Single<String> saveMPFMessageToS3(Message message, String s3MessageKey,
                                             S3TypeEnum s3TypeEnum) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> com.tracelink.dnp.utils.parser.Json.encode(message).toSingle()
                        .flatMap(messagePayloadJson ->
                                mpfS3Client.putObjectAsBytes(s3MessageKey, messagePayloadJson.getBytes(), s3TypeEnum))
                        .doOnEvent((resp, ex) -> sample.stop(s3WriteMetricTimer)))
                .map(resp -> {
                    message.setS3VersionId(resp.versionId());
                    return s3MessageKey;
                });
    }

    /**
     * Saves the given MPF V2 Message to s3 transfer bucket using mpf s3 client and updates message with new version id.
     *
     * @param message     message to store in s3 transfer bucket
     * @return full s3 key of the object that was stored
     */
    public Single<String> saveMPFMessageToTransferS3(Message message) {
        return saveMPFMessageToS3(message, generateKey(message.getMessageProcessingId(),
                message.getContext().getHeaders().getContext().getOwnerId(),
                message.getMessageProcessingStartedTime(),
                message.getContext().getHeaders().getDataspace(),
                S3TypeEnum.TRANSFER), S3TypeEnum.TRANSFER);
    }

    /**
     * For a given list of presignedUrls, copy each to MPF S3 locations and return an updated payload string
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
                                                           Message message,
                                                           ContextLogger logger) {
        return Observable.fromIterable(sourcePresignedUrlFieldNames).flatMapCompletable(sourcePresignedUrlFieldName -> {
            Timer.Sample sample = Timer.start();
            return copyPresignedUrlToMPFS3LocationIfNeeded(sourcePresignedUrlFieldName, payload, payloadSchemaName,
                            message, logger)
                    .doOnEvent((resp) -> sample.stop(s3CopyPayloadTimer));
        });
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
     * @return Json encoded payload string updated with the destination s3 keys where each presigned url was copied.
     */
    private Completable copyPresignedUrlToMPFS3LocationIfNeeded(String sourcePresignedUrlFieldPath,
                                                                Map<String, Object> payload,
                                                                String payloadSchemaName, Message message,
                                                                ContextLogger logger) {
        return Single.fromCallable(() -> Arrays.stream(sourcePresignedUrlFieldPath
                        .split(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR))).collect(Collectors.toList()))
                .flatMapCompletable(fields -> copyUrlFileAndReplaceWithUri(fields, sourcePresignedUrlFieldPath, payload,
                        message.getS3MessageKey(), -1, logger, false, message))
                .onErrorResumeNext(err -> Completable.error(new MPFBadRequestException(String.format(
                        PRESIGNED_URL_COPY_FAILED, sourcePresignedUrlFieldPath, payloadSchemaName),
                        err)));
    }

    /**
     * For a given list of presignedUrls, copy each to MPF S3 locations and return an updated payload string
     *
     * @param sourcePresignedUrlFieldNames Field names containing presigned urls to copy
     * @param payload                      Message payload to update with destination MPF S3 locations
     * @param payloadSchemaName            Payload schema name of payload to update
     * @param logger                       ContextLogger
     * @param originalMessage              original message in error
     * @return Completable
     */
    public Completable copyPresignedUrlsToMPFS3TransferLocation(List<String> sourcePresignedUrlFieldNames,
                                                        Map<String, Object> payload,
                                                        String payloadSchemaName,
                                                        ContextLogger logger, Message originalMessage) {
        return Observable.fromIterable(sourcePresignedUrlFieldNames).flatMapCompletable(sourcePresignedUrlFieldName -> {
            Timer.Sample sample = Timer.start();
            return copyPresignedUrlToMPFS3TransferLocation(sourcePresignedUrlFieldName, payload, payloadSchemaName,
                    originalMessage, logger)
                    .doOnEvent((resp) -> sample.stop(s3CopyPayloadTimer));
        });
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
     *
     * @return Json encoded payload string updated with the destination s3 keys where each presigned url was copied.
     */
    private Completable copyPresignedUrlToMPFS3TransferLocation(String sourcePresignedUrlFieldPath,
                                                                Map<String, Object> payload,
                                                                String payloadSchemaName, Message message,
                                                                ContextLogger logger) {
        return Single.fromCallable(() -> Arrays.stream(sourcePresignedUrlFieldPath
                        .split(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR))).collect(Collectors.toList()))
                .flatMapCompletable(fields -> copyUrlFileAndReplaceWithUri(fields, sourcePresignedUrlFieldPath, payload,
                        message.createS3TransferMessageKeyForSelf(), -1, logger, true, message))
                .onErrorResumeNext(err -> Completable.error(new MPFBadRequestException(String.format(
                        PRESIGNED_URL_COPY_FAILED, sourcePresignedUrlFieldPath, payloadSchemaName),
                        err)));
    }

    /**
     * Recursively traverse the payload object to determine  if a pre-signed URL field contains URL(s). If a URL,
     * is found, check if the object is currently in MPF's s3 location. If the file is not in MPF's s3, copy the file
     * into MPF's static s3 location. If the message is multi-region, also copy the file into MPF's transfer s3 location
     *
     * @param fieldNames        List of field names representing the path to the field within the payload structure
     *                          (e.g.field with structure {'data': {'nestedObject': {'fieldA': 'pre-signedUrl}}}
     *                          would be represented [data,nestedObject,fieldA]
     * @param fieldPathKey      String representation of the fields path to the fields in the payload structure
     * @param payload           Payload to examine for pre-signed URL fields
     * @param messageKey        S3 Message Key
     * @param index             Index in array if field is contained in an array, else -1
     * @param logger            ContextLogger
     * @param isUri             Indicate whether this message contains URIs (true) or URLs (false) to copy
     * @param message           Message
     * @return                  Completable
     */
    private Completable copyUrlFileAndReplaceWithUri(List<String> fieldNames, String fieldPathKey,
                                                     Map<String, Object> payload,
                                                     String messageKey, int index,
                                                     ContextLogger logger, boolean isUri,
                                                     Message message) {
        return Single.fromCallable(fieldNames::isEmpty)
                .flatMapCompletable(isEmpty -> {
                    if (!isEmpty) {
                        Object currentFieldValue = payload.get(fieldNames.get(0));
                        if (currentFieldValue instanceof String) {
                            return updateToUriAndCopyFileIfNeeded(fieldNames, fieldPathKey, payload, messageKey, index,
                                    logger, isUri, currentFieldValue, message);
                        } else {
                            return traverseToFindUrl(fieldNames, fieldPathKey, messageKey, index, logger, isUri,
                                    currentFieldValue, message);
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
     * @param messageKey        S3 Message Key
     * @param index             Index in array if field is contained in an array, else -1
     * @param logger            ContextLogger
     * @param isUri             Indicate whether this message contains URIs (true) or URLs (false) to copy
     * @param currentFieldValue Object representing current field inside the array
     * @param message           Message
     * @return Completable
     */
    private Completable traverseToFindUrl(List<String> fieldNames, String fieldPathKey, String messageKey, int index,
                                          ContextLogger logger, boolean isUri, Object currentFieldValue,
                                          Message message) {
        if (currentFieldValue != null && fieldNames.size() > 1) {
            // Further traversing needed
            String previousField = fieldNames.remove(0);
            if (currentFieldValue instanceof ArrayList) {
                return handleArrayField(fieldNames, fieldPathKey, messageKey, index, logger, isUri,
                        (ArrayList<Object>) currentFieldValue, previousField, message);
            } else {
                logger.debug(() -> "URL not found at level [" + previousField
                        + "] Traversing to next level [" + fieldNames.get(0) + "]");
                return copyUrlFileAndReplaceWithUri(fieldNames, fieldPathKey,
                        (Map<String, Object>) currentFieldValue, messageKey, -1,
                        logger, isUri, message);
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
     * @param messageKey        S3 Message Key
     * @param index             Index in array if field is contained in an array, else -1
     * @param logger            ContextLogger
     * @param isUri             Indicate whether this message contains URIs (true) or URLs (false) to copy
     * @param currentFieldValue Object representing current field which is an array
     * @param arrayFieldName    Name of field which is an array
     * @return List of pairs of File Name and its pre-signed URL
     */
    private Completable handleArrayField(List<String> fieldNames, String fieldPathKey, String messageKey, int index,
                                         ContextLogger logger, boolean isUri, ArrayList<Object> currentFieldValue,
                                         String arrayFieldName, Message message) {
        logger.debug(() -> "Found array at field: " + arrayFieldName);
        String updatedFieldPath = index > -1
                ? updateFieldPathForIndex(fieldNames, fieldPathKey, index)
                : fieldPathKey;
        return traverseArrayToReplaceWithUri(fieldNames, updatedFieldPath,
                currentFieldValue, messageKey, logger, isUri, message);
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
     * @param messageKey        S3 Message Key
     * @param index             Index in array if field is contained in an array, else -1
     * @param logger            ContextLogger
     * @param isUri             Indicate whether this message contains URIs (true) or URLs (false) to copy
     * @param currentFieldValue Object representing current field which is an array
     * @return List of pairs of File Name and its pre-signed URL
     */
    private Completable updateToUriAndCopyFileIfNeeded(List<String> fieldNames, String fieldPathKey,
                                                       Map<String, Object> payload, String messageKey,
                                                       int index, ContextLogger logger, boolean isUri,
                                                       Object currentFieldValue,
                                                       Message message) {
        return Single.fromCallable(() -> String.valueOf(currentFieldValue)).flatMapCompletable(presSignedUrl ->
                (isUri ? Single.just(presSignedUrl)
                        : getURIFromURL(presSignedUrl).toSingle())
                        .flatMapCompletable(uri -> {
                            boolean isStaticMpfS3 = isStaticMPFS3Location(uri);
                            if ((isUri && isStaticMpfS3) || (!isUri && !isStaticMpfS3)) {
                                return copyPreSignedUrlFile(fieldNames, fieldPathKey, payload, messageKey, index,
                                        logger, message, presSignedUrl);
                            } else {
                                if (MultiRegionMessageUtils.isOutgoingMessageMultiRegion(message)) {
                                    logger.debug(() -> "Pre-signed URL for field: [" + fieldNames.get(0)
                                            + "] is already in MPF's STATIC s3, but the message is multi region, so the"
                                            + " file will be copied into the TRANSFER bucket");
                                    return copyMultiRegionFileFromUrlAndUpdateMessageSize(fieldPathKey, logger,
                                            message, presSignedUrl, getFileName(fieldPathKey, index), fieldNames.get(0),
                                            payload);
                                } else {
                                    return replaceUrlWithUri(fieldNames, payload, logger, message, uri);
                                }
                            }
                        }));
    }

    /**
     * Replace the URL with a URI for a file already in MPF's S3.
     *
     * @param fieldNames    List of String fields representing hierarchy in the payload
     * @param payload       Payload to replace URL on
     * @param logger        Context Logger
     * @param message       Message containing pre-signed URLs
     * @param uri           URI to replace URL with
     * @return Completable
     */
    private Completable replaceUrlWithUri(List<String> fieldNames, Map<String, Object> payload, ContextLogger logger,
                                          Message message, String uri) {
        logger.debug(() -> "Pre-signed URL for field: [" + fieldNames.get(0)
                + "] is already in MPF's s3. Replacing with URI: " + uri);
        payload.put(fieldNames.get(0), uri);
        return Single.fromCallable(Timer::start)
                .flatMapCompletable(sample -> mpfS3Client.getObjectAttributes(uri)
                        .flatMapCompletable(attrResp -> {
                            message.increaseTotalMessageSize(attrResp.objectSize());
                            return Completable.complete();
                        }).doOnEvent((err) -> sample.stop(getObjectAttributesTimer)));
    }

    /**
     * Copy pre-signed URL file referenced on payload to MPF's static s3 location, and if the message is multi-region,
     * also copy to MPF's transfer s3 location. Also, update the
     *
     * @param fieldNames    List of field hierarchy to pre-signed URL field
     * @param fieldPathKey  String field path key to pre-signed URL field
     * @param payload       Payload to extract URL from and replace with URI
     * @param messageKey    Message s3 key
     * @param index         Index in array if field is contained in an array, else -1
     * @param logger        Context Logger
     * @param message       Message to copy pre-signed URL files for
     * @param presSignedUrl Pre-signed URL extracted from field
     * @return Completable
     */
    private Completable copyPreSignedUrlFile(List<String> fieldNames, String fieldPathKey, Map<String, Object> payload,
                                             String messageKey, int index, ContextLogger logger, Message message,
                                             String presSignedUrl) {
        String fileName = getFileName(fieldPathKey, index);
        String localKey = generateDestinationS3KeyForPresignedUrl(fileName, messageKey, message);
        boolean isMultiRegion = MultiRegionMessageUtils.isOutgoingMessageMultiRegion(message);
        String finalKey = isMultiRegion ? generateDestinationS3KeyForPresignedUrl(fileName,
                message.createS3TransferMessageKeyForSelf(), message)
                : localKey;
        logger.debug(() -> "Replacing pre-signed URL for field: ["
                + fieldNames.get(0) + "] with URI: " + finalKey);
        payload.put(fieldNames.get(0), finalKey);

        return mpfS3Client.copyPresignedUrl(presSignedUrl, localKey,
                        message.getContext().getPublishingOwnerId(), false)
                .doOnSuccess(contentLength -> {
                    logCopySuccess(fieldPathKey, message.getMessageProcessingId(), false, localKey, logger);
                    message.increaseTotalMessageSize(contentLength);
                })
                .flatMapCompletable(contentLength -> {
                    if (isMultiRegion) {
                        return mpfS3Client.copyObjectFromUri(S3TypeEnum.STATIC, localKey, S3TypeEnum.TRANSFER,
                                finalKey).ignoreElement();
                    } else {
                        return Completable.complete();
                    }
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
        String fileName = index > -1
                ? fieldPathKey + "[" + index + "]"
                : fieldPathKey;
        return fileName;
    }

    /**
     * Copy a file to the transfer bucket from a pre-signed URL and increase the total message size based on content
     * length.
     *
     * @param fieldPathKey  Path to the field in the payload
     * @param logger        Context Logger
     * @param message       Message to copy files for
     * @param presSignedUrl Pre-signed URL extracted from payload field
     * @param fileName      File name to suffix URI with
     * @return Completable
     */
    private Completable copyMultiRegionFileFromUrlAndUpdateMessageSize(String fieldPathKey, ContextLogger logger,
                                                                       Message message, String presSignedUrl,
                                                                       String fileName, String fieldName,
                                                                       Map<String, Object> payload) {
        return Single.fromCallable(() -> generateDestinationS3KeyForPresignedUrl(fileName,
                        message.createS3TransferMessageKeyForSelf(), message))
                .flatMapCompletable(finalKey -> copyMultiRegionFileFromUrl(message, presSignedUrl, finalKey)
                        .flatMapCompletable(contentLength -> {
                            logCopySuccess(fieldPathKey, message.getMessageProcessingId(), true,
                                    finalKey, logger);
                            message.increaseTotalMessageSize(contentLength);
                            payload.put(fieldName, finalKey);
                            return Completable.complete();
                        }));
    }

    /**
     * Copy a file to the transfer bucket for a multi-region message.
     *
     * @param message       Message
     * @param presSignedUrl Pre-signed URL referencing file to copy
     * @param s3FinalKey    s3 URI to copy file to
     * @return Single of long content length
     */
    private Single<Long> copyMultiRegionFileFromUrl(Message message, String presSignedUrl, String s3FinalKey) {
        return mpfS3Client.copyPresignedUrl(presSignedUrl, s3FinalKey,
                message.getContext().getPublishingOwnerId(), true);
    }

    /**
     * Print success log for copy operation.
     *
     * @param fieldPath             Path to the field in the payload
     * @param messageProcessingId   Message processing ID
     * @param isMultiRegion         indicate if the copy was to the static or transfer bucket
     * @param uri                   URI file was saved at
     * @param logger                Context Logger
     */
    private void logCopySuccess(String fieldPath, String messageProcessingId, boolean isMultiRegion, String uri,
                                ContextLogger logger) {
        logger.debug(() -> String.format("Successfully copied file at path %s for message with messageProcessingId %s "
                + " and URI: %s to the %s bucket",
                fieldPath, messageProcessingId, uri, isMultiRegion ? "TRANSFER" : "STATIC"));
    }

    /**
     * Traverse an array element found in the payload. Creates a temp field names list for each array member.
     * Flattens the returned lists into a single list.
     *
     * @param fieldNames        List of field names representing the path to the field within the payload structure
     * @param fieldPathKey      String representation of the fields path to the fields in the payload structure
     * @param fieldArray        Payload field that is an array
     * @param messageKey        S3 Message Key
     * @param logger            ContextLogger
     * @param isUri             Indicate whether this message contains URIs (true) or URLs (false) to copy
     * @return List of pairs of File Name and its pre-signed URL
     */
    private Completable traverseArrayToReplaceWithUri(List<String> fieldNames,
                                                                            String fieldPathKey,
                                                                            ArrayList<Object> fieldArray,
                                                                            String messageKey,
                                                                            ContextLogger logger,
                                                                            boolean isUri,
                                                                            Message message) {
        AtomicInteger arrayIndex = new AtomicInteger(0);
        return Observable.fromIterable(fieldArray).flatMapCompletable(currentField -> {
            if (currentField instanceof Map) {
                List<String> tempFieldNames = new ArrayList<>(fieldNames);
                return copyUrlFileAndReplaceWithUri(tempFieldNames, fieldPathKey, (Map<String, Object>) currentField,
                        messageKey, arrayIndex.getAndIncrement(), logger, isUri, message);
            } else {
                return Completable.complete();
            }
        });
    }

    /**
     * Recursively traverse the payload to find any URL values. If found, generate a pre-signed URL and replace the
     * URI value.
     *
     * @param fieldNames        List of field names representing the path to the field within the payload structure
     *                          (e.g.field with structure {'data': {'nestedObject': {'fieldA': 'pre-signedUrl}}}
     *                          would be represented [data,nestedObject,fieldA]
     * @param payload           Payload to examine for pre-signed URL fields containing URIs
     * @param mpfs3Client       MPF s3 client used to generate pre-signed URLs
     * @param payloadSchemaName Schema name of payload object
     * @return Completable
     */
    private Completable generatePreSignedUrlAndReplaceUri(List<String> fieldNames, Map<String, Object> payload,
                                                          MPFS3Client mpfs3Client, String payloadSchemaName) {
        return Single.fromCallable(fieldNames::isEmpty)
                .flatMapCompletable(isEmpty -> {
                    if (!isEmpty) {
                        Object currentField = payload.get(fieldNames.get(0));
                        if (currentField instanceof String && isMPFS3Location((String)currentField)) {
                            if (isTransferMPFS3Location((String) currentField)) {
                                contextLogger.debug(() -> "Generating pre-signed URL for field: [" + currentField
                                        + "] and payload: " + payloadSchemaName + " in MPF Transfer");
                                payload.put(fieldNames.get(0),
                                        mpfs3Client.generatePresignedUrlTransfer(String.valueOf(currentField)));
                            } else {
                                contextLogger.debug(() -> "Generating pre-signed URL for field: [" + currentField
                                        + "] and payload: " + payloadSchemaName + " in MPF Static");
                                payload.put(fieldNames.get(0),
                                        mpfs3Client.generatePresignedUrl(String.valueOf(currentField)));
                            }
                            return Completable.complete();
                        } else {
                            // Not string, check if further traversing is needed
                            if (currentField != null && fieldNames.size() > 1) {
                                // Further traversing needed
                                contextLogger.debug(() -> "URI not found at level [" + fieldNames.get(0)
                                        + "] Traversing to next level [" + fieldNames.get(1) + "]");
                                fieldNames.remove(0);
                                if (currentField instanceof ArrayList) {
                                    return traverseArrayToReplaceWithUrl(fieldNames, (ArrayList<Object>) currentField,
                                            mpfs3Client, payloadSchemaName);
                                } else {
                                    return generatePreSignedUrlAndReplaceUri(fieldNames,
                                            (Map<String, Object>) currentField, mpfs3Client, payloadSchemaName);
                                }
                            } else {
                                // if currentField is string, then isMpfS3Location is false based on above logic
                                if (currentField instanceof String) {
                                    contextLogger.debug(() -> "Field: ["
                                            + fieldNames.get(0)
                                            + "] found, but does not contain MPF S3 URI, ignoring.");
                                } else {
                                    // field was null, return empty
                                    contextLogger.debug(() -> "Field: [" + fieldNames.get(0) + "] is null, ignoring");
                                }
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
     * Traverse an array field on the payload to generate pre-signed URLs and replace the URI values.
     *
     * @param fieldNames        List of field names representing the path to the field within the payload structure
     * @param fieldArray        Field on payload that is an array
     * @param mpfs3Client       MPF S3 Client
     * @param payloadSchemaName Payload schema name
     * @return Completable
     */
    private Completable traverseArrayToReplaceWithUrl(List<String> fieldNames, ArrayList<Object> fieldArray,
                                                      MPFS3Client mpfs3Client, String payloadSchemaName) {
        return Observable.fromIterable(fieldArray).flatMapCompletable(currentField -> {
            if (currentField instanceof Map) {
                List<String> tempFieldNames = new ArrayList<>(fieldNames);
                return generatePreSignedUrlAndReplaceUri(tempFieldNames, (Map<String, Object>) currentField,
                        mpfs3Client, payloadSchemaName);
            } else {
                return Completable.complete();
            }
        });
    }

    /**
     * Get URI for a given pre-signed URL
     *
     * @param presignedUrl Pre-signed URL to get the URI for.
     * @return URI for object referenced by URL.
     */
    private Try<String> getURIFromURL(String presignedUrl) {
        Try<String> uri;
        try {
            URL url = new URL(presignedUrl);
            // strip leading '/' from path
            uri = Try.ofNullable(url.toURI().getPath().substring(1));
        } catch (Exception err) {
            uri = Try.failure(err);
        }
        return uri;
    }

    /**
     * Check if given uri is present in the expected MPF S3 location based on the url's uri and host
     *
     * @param uri         URI to check
     * @return Single of true if uri exists in an MPF S3 location. Single of false otherwise.
     */
    public Boolean isMPFS3Location(String uri) {
        return MPFS3PATHPATTERN.matcher(uri).find();
    }

    /**
     * Check if given uri is present in the expected MPF transfer S3 location based on the url's uri and host
     *
     * @param uri         URI to check
     * @return Single of true if uri exists in an MPF S3 location. Single of false otherwise.
     */
    private static Boolean isTransferMPFS3Location(String uri) {
        return MPFS3TRANSFERPATTERN.matcher(uri).find();
    }

    /**
     * Check if given uri is present in the expected MPF S3 location based on the url's uri and host
     *
     * @param uri         URI to check
     * @return Single of true if uri exists in an MPF S3 location. Single of false otherwise.
     */
    public Boolean isStaticMPFS3Location(String uri) {
        return MPFS3STATICPATHPATTERN.matcher(uri).find();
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
        boolean isResponse = message.getMessageClass().isResponse
                || message.getMessageClass() == MPFMessageClass.ERROR_RESPONSE;
        return String.format("%s-%s%s", s3MessageKey, isResponse ? "response-" : "", presignedUrlFieldName
                .replaceAll(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR), S3_CLASS_SEPARATOR));
    }

    /**
     * For a given list of MPF S3 locations, generate a presigned url for each, and return an updated payload string
     *
     * @param sourcePresignedUrlFieldNames Field names containing mpf s3 locations to generate presigned urls for
     * @param payload                      Message payload to update with pre-signed urls
     * @param payloadSchemaName            Payload schema name of payload to update
     * @return Json encoded payload string updated with the generated presigned urls.
     */
    public Single<String> generatePresignedUrlsFromMPFS3Location(List<String> sourcePresignedUrlFieldNames,
                                                                 Map<String, Object> payload,
                                                                 String payloadSchemaName) {
        return Observable.fromIterable(sourcePresignedUrlFieldNames)
                .flatMapCompletable(sourcePresignedUrlFieldName -> generatePresignedUrlFromMPFS3Location(
                        sourcePresignedUrlFieldName, payload, payloadSchemaName, mpfS3Client))
                .andThen(Single.defer(() -> Single.just(Json.encode(payload))));
    }

    /**
     * Generate pre-signed url for given s3 file.
     *
     * @param sourceS3Key S3 location to generate pre-signedurl for.
     * @return Generated pre-signed url.
     * @throws URISyntaxException If generated a bad presigned url
     */
    public String generatePresignedUrlTransfer(String sourceS3Key) throws URISyntaxException {
        return mpfS3Client.generatePresignedUrlTransfer(sourceS3Key);
    }

    /**
     * Generate a presignedUrl for a MPF S3 location and update the payload's presigned url field with the new url
     *
     * @param sourcePresignedUrlFieldPath Field name containing presigned url to copy
     * @param payload                     Message payload to update with destination MPF S3 location
     * @param payloadSchemaName           Payload schema name of payload to update
     * @param mpfS3Client                 MPF S3 client
     * @return Json encoded payload string updated with the destination s3 keys where each presigned url was copied.
     */
    private Completable generatePresignedUrlFromMPFS3Location(String sourcePresignedUrlFieldPath,
                                                              Map<String, Object> payload, String payloadSchemaName,
                                                              MPFS3Client mpfS3Client) {
        return Single.fromCallable(Timer::start)
                .flatMapCompletable(sample ->
                        generatePreSignedUrlAndReplaceUri(Arrays.stream(sourcePresignedUrlFieldPath
                                                .split(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR)))
                                        .collect(Collectors.toList()),
                                payload, mpfS3Client, payloadSchemaName)
                                .doOnEvent(resp -> sample.stop(s3GeneratePresignedUrlTimer))).onErrorResumeNext(err ->
                        Completable.error(new MPFBadRequestException(String.format(PRESIGNED_URL_GENERATE_FAILED,
                                sourcePresignedUrlFieldPath, payloadSchemaName), err)));
    }

    /**
     * Generate the s3 key for the static bucket that a v2 message will reference and be stored at.
     *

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
     * Create policy client for MPF, this method is temporary before AnthZ support will be enabled for MPF in SDK 2.7
     * // TODO (TLNK-22453): create policy client by using token once MPF Authz support is available
     *
     * @param messageProcessingId   Message processing ID
     * @param ownerId               the ownerId of the message
     * @param publishedTime         timestamp message was published
     * @param dataspace             data space
     * @param s3TypeEnum            S3 bucket type to generate key for
     * @return String key
     */
    public static String generateKey(String messageProcessingId, String ownerId, long publishedTime,
                                     String dataspace, S3TypeEnum s3TypeEnum) {
        String delimiter = "/";
        return String.join(delimiter,
                s3TypeEnum.toString().toLowerCase(),
                dataspace,
                GlobalConstants.MPF_SYSTEM_NAME,
                getDateFromEpochTime(publishedTime),
                ownerId,
                messageProcessingId
        );
    }
}
