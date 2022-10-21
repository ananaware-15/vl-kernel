/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.factory.S3ClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.utils.exceptions.DecodeException;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;

import java.nio.charset.StandardCharsets;
import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.MPF_SYSTEM_NAME;

/**
 * Mpf s3 helper class handles retrieving and storing mpf messages to and from s3.
 * <p>
 * Created 10JUN2020
 *
 * @author jlaske
 */
public class MPFS3Helper {
    public static final String S3_RETURNED_EMPTY_RESPONSE =
            "MPFS3Helper returned an empty response.";
    public static final String UTC_TIMEZONE_ID = "Etc/UTC";
    private static final String S3_CLASS_SEPARATOR = "-";
    private final ContextLogger contextLogger;
    private final ModuleContext moduleContext;
    private final Vertx vertx;
    private final Timer s3ReadMetricTimer;
    private final Timer s3WriteMetricTimer;

    /**
     * Parameterized Constructor.
     *
     * @param contextLogger the context logger.
     * @param moduleContext the moduleContext.
     * @param vertx         the vertx instance
     */
    public MPFS3Helper(ContextLogger contextLogger, ModuleContext moduleContext, Vertx vertx) {
        this.moduleContext = moduleContext;
        this.contextLogger = contextLogger;
        this.vertx = vertx;

        //Metrics
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        s3ReadMetricTimer = metricRegistry.timer(MPFKafkaConsumer.class, "s3.read.request.latency");
        s3WriteMetricTimer = metricRegistry.timer(MPFKafkaConsumer.class, "s3.write.request.latency");
    }

    /**
     * Generates an s3 key for a v2 message. Only used for S3ClientRx.
     *
     * @param keyRelative   Message processing ID
     * @param ownerId       the ownerId of the message
     * @param publishedDate date message was published
     * @return String key
     */
    protected static String generateKeyForS3ClientRx(String keyRelative, String ownerId,
                                                     String publishedDate) {
        String delimiter = "/";
        return String.join(delimiter,
                publishedDate,
                ownerId,
                keyRelative
        );
    }

    /**
     * Retrieves the MPF V1 Message from s3.
     *
     * @param s3ObjectId  s3 id of object to get
     * @param dnpHeaders  dnp headers object
     * @param mpfs3Client the mpf s3 client
     * @return json string of object retrieved from s3
     */
    public Single<String> getMPFMessageFromS3(String s3ObjectId,
                                              DNPMessageHeaderInternal dnpHeaders,
                                              MPFS3Client mpfs3Client) {
        Timer.Sample sample = Timer.start();
        return mpfs3Client.readFromS3(s3ObjectId, dnpHeaders.getDataSpace())
                .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer))
                .map(responseBytes -> {
                    String responseString = new String(responseBytes.asByteArray());
                    contextLogger.debug(() -> "Response string from s3: " + MessageUtils
                            .censorAuthZToken(responseString));
                    return responseString;
                });
    }

    /**
     * Retrieves the MPF V2 Message from s3.
     *
     * @param s3ObjectId                   s3 id of object to get
     * @param ownerId                      owner id of the message
     * @param dataspace                    dataspace of the message
     * @param messageProcessingStartedTime UTC time that message processing was started
     * @param mpfs3Client                  the mpf s3 client
     * @param messageLogger                logger from the message being processed
     * @return json string of object retrieved from s3
     */
    public Single<String> getMPFMessageFromS3(String s3ObjectId,
                                              String ownerId,
                                              String dataspace,
                                              long messageProcessingStartedTime,
                                              MPFS3Client mpfs3Client,
                                              ContextLogger messageLogger) {
        Timer.Sample sample = Timer.start();
        String publishedDate = getDateFromEpochTime(messageProcessingStartedTime);
        return mpfs3Client.readFromS3(s3ObjectId, ownerId, publishedDate, dataspace)
                .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer))
                .map(responseBytes -> {
                    String responseString = new String(responseBytes.asByteArray());
                    messageLogger.debug(() -> "Response string from s3: " + MessageUtils
                            .censorAuthZToken(responseString));
                    return responseString;
                });
    }

    /**
     * Retrieves the MPF V2 Message from s3.
     *
     * @param s3MessageKey  full s3 key of object to get
     * @param mpfs3Client   the mpf s3 client
     * @param messageLogger logger from the message being processed
     * @return json string of object retrieved from s3
     */
    public Single<String> getMPFMessageFromS3(String s3MessageKey,
                                              MPFS3Client mpfs3Client,
                                              ContextLogger messageLogger) {
        Timer.Sample sample = Timer.start();
        return mpfs3Client.readFromS3(s3MessageKey)
                .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer))
                .map(responseBytes -> {
                    String responseString = new String(responseBytes.asByteArray());
                    messageLogger.debug(() -> "Response string from s3: " + MessageUtils
                            .censorAuthZToken(responseString));
                    return responseString;
                });
    }

    /**
     * Retrieves the MPF V2 Message from s3 using worldview S3 client.
     *
     * @param s3ObjectId                   s3 id of object to get
     * @param ownerId                      owner id of the message
     * @param messageProcessingStartedTime UTC time that message processing was started
     * @param s3Client                     the worldview s3 client
     * @param logger                       context logger
     * @return json string of object retrieved from s3
     */
    public Single<String> getMPFMessageFromS3(String s3ObjectId,
                                              String ownerId,
                                              long messageProcessingStartedTime,
                                              S3ClientRx s3Client,
                                              ContextLogger logger) {
        Timer.Sample sample = Timer.start();
        String publishedDate = getDateFromEpochTime(messageProcessingStartedTime);
        String fullKey = generateKeyForS3ClientRx(s3ObjectId, ownerId, publishedDate);
        return s3Client.getUnmodeledObjectAsBytes(S3TypeEnum.STATIC, fullKey)
                .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer))
                .switchIfEmpty(Single.error(new RuntimeException("Failed to read file with key " + fullKey
                        + " from s3.")))
                .map(messageBytes -> new String(messageBytes, StandardCharsets.UTF_8))
                .doOnSuccess(responseString -> logger.debug(() -> "Response string from s3: " + MessageUtils
                        .censorAuthZToken(responseString)));
    }

    /**
     * Retrieves the MPF V2 Message from s3.
     *
     * @param s3ObjectId                   s3 id of object to get
     * @param messageProcessingStartedTime UTC time that message processing was started
     * @param ownerId                      owner id of the message
     * @param dataspace                    dataspace of message to get
     * @param mpfS3Client                  the mpf s3 client
     * @param messageLogger                the logger from message being processed
     * @return json string of object retrieved from s3
     */
    public Single<Message> getAndDecodeS3File(String s3ObjectId, long messageProcessingStartedTime,
                                              String ownerId, String dataspace, MPFS3Client mpfS3Client,
                                              ContextLogger messageLogger) {
        return getMPFMessageFromS3(s3ObjectId, ownerId, dataspace,
                messageProcessingStartedTime, mpfS3Client, messageLogger)
                .map(responseString ->
                        com.tracelink.dnp.utils.parser.Json.IMPL.decodeValueRelaxed(responseString, Message.class)
                                .orElseThrow(ex -> new DecodeException("Failed to decode s3 file to Message class with"
                                        + " id: " + s3ObjectId + " and time: " + messageProcessingStartedTime)));
    }

    /**
     * Retrieves the MPF V2 Message from s3.
     *
     * @param s3MessageKey  full s3 key of message to get from s3
     * @param mpfS3Client   the mpf s3 client
     * @param messageLogger the logger from message being processed
     * @return json string of object retrieved from s3
     */
    public Single<Message> getAndDecodeS3File(String s3MessageKey, MPFS3Client mpfS3Client,
                                              ContextLogger messageLogger) {
        return getMPFMessageFromS3(s3MessageKey, mpfS3Client, messageLogger)
                .map(responseString ->
                        com.tracelink.dnp.utils.parser.Json.IMPL.decodeValueRelaxed(responseString, Message.class)
                                .orElseThrow(ex -> new DecodeException("Failed to decode s3 file to Message class with"
                                        + " key: " + s3MessageKey)));
    }

    /**
     * Retrieves the MPF V2 Message from s3 using worldview s3 client.
     *
     * @param s3ObjectId                   s3 id of object to get
     * @param messageProcessingStartedTime UTC time that message processing was started
     * @param ownerId                      owner id of the message
     * @param s3Client                     the worldview s3 client
     * @param logger                       context logger
     * @return json string of object retrieved from s3
     */
    public Single<Message> getAndDecodeS3File(String s3ObjectId, long messageProcessingStartedTime,
                                              String ownerId, S3ClientRx s3Client, ContextLogger logger) {
        return getMPFMessageFromS3(s3ObjectId, ownerId, messageProcessingStartedTime, s3Client, logger)
                .map(responseString ->
                        com.tracelink.dnp.utils.parser.Json.IMPL.decodeValueRelaxed(responseString, Message.class)
                                .orElseThrow(ex -> new DecodeException("Failed to decode s3 file to Message class with"
                                        + " id: " + s3ObjectId + " and time: " + messageProcessingStartedTime)));
    }

    /**
     * Saves the given MPF V1 Message to s3.
     *
     * @param messageInternal the internal s3 message to store.
     * @param sample          the timer sample
     * @param mpfs3Client     the mpf s3 client
     * @return a Single containing the kafkaMessageInternal
     */
    @Deprecated
    //TODO TLNK-39498 This is only used by MessageClientBase. Once that class is updated
    public Single<MPFKafkaMessageInternal> saveMPFMessageToS3(MessageInternal messageInternal,
                                                              Timer.Sample sample,
                                                              MPFS3Client mpfs3Client) {
        MPFKafkaMessageInternal kafkaMessageInternal =
                MessageUtils.createMpfKafkaMessageFromMessageInternal(messageInternal, contextLogger, moduleContext);
        return mpfs3Client.putObjectAsBytes(kafkaMessageInternal.getS3ObjectId(),
                        Json.encode(messageInternal).getBytes(),
                        messageInternal.getDnpMessageHeaderInternal().getDataSpace())
                .doOnEvent((resp, ex) -> sample.stop(s3WriteMetricTimer))
                .flatMap(putObjectResponse -> Single.fromCallable(() -> kafkaMessageInternal));
    }

    /**
     * Saves the given MPF V1 Message to s3.
     *
     * @param messageInternal the internal s3 message to store.
     * @param sample          the timer sample
     * @param contextReqs     context reqs
     * @return a Single containing the kafkaMessageInternal
     */
    public Single<MPFKafkaMessageInternal> saveMPFMessageToS3(MessageInternal messageInternal,
                                                              Timer.Sample sample, MPFContextReqsCarrier contextReqs) {
        MPFKafkaMessageInternal kafkaMessageInternal =
                MessageUtils.createMpfKafkaMessageFromMessageInternal(messageInternal, contextLogger, moduleContext);
        return getS3Client(contextReqs, kafkaMessageInternal)
                .flatMap(s3Client -> s3Client
                        .putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, kafkaMessageInternal.getS3ObjectId(),
                                Json.encode(messageInternal).getBytes())
                        .doOnEvent((resp, ex) -> sample.stop(s3WriteMetricTimer))
                        .flatMap(putObjectResponse -> Single.fromCallable(() -> kafkaMessageInternal)));
    }

    /**
     * Saves the given MPF V1 Message to s3.
     *
     * @param messagePayloadJson    message payload json to store in s3
     * @param messageHeaderInternal dnp header object
     * @param messageProcessingId   message processing ID
     * @param version               version of the object being stored
     * @param mpfs3Client           the mpf s3 client
     * @return s3 id of the object that was stored
     */
    public Single<String> saveMPFMessageToS3(String messagePayloadJson,
                                             DNPMessageHeaderInternal messageHeaderInternal,
                                             String messageProcessingId, int version,
                                             MPFS3Client mpfs3Client) {
        String s3ObjectId = MessageUtils.generateS3ObjectId(messageProcessingId, version);
        Timer.Sample sample = Timer.start();
        return mpfs3Client.putObjectAsBytes(s3ObjectId,
                        messagePayloadJson.getBytes(),
                        messageHeaderInternal.getDataSpace())
                .doOnEvent((resp, ex) -> sample.stop(s3WriteMetricTimer))
                .map(ign -> s3ObjectId);
    }

    /**
     * Saves the given MPF V2 Message to s3 using mpf s3 client.
     *
     * @param messagePayloadJson           message payload json to store in s3
     * @param ownerId                      owner id of the message
     * @param dataspace                    dataspace for the message
     * @param messageProcessingId          message processing ID
     * @param messageProcessingStartedTime UTC time that message processing was started
     * @param mpfs3Client                  the mpf s3 client
     * @return full s3 key of the object that was stored
     */
    public Single<String> saveMPFMessageToS3(String messagePayloadJson,
                                             String ownerId,
                                             String dataspace,
                                             String messageProcessingId,
                                             long messageProcessingStartedTime,
                                             MPFS3Client mpfs3Client) {
        return saveMPFMessageToS3(messagePayloadJson, MPFS3Client.generateKeyV2(messageProcessingId, ownerId,
                getDateFromEpochTime(messageProcessingStartedTime), dataspace), mpfs3Client);
    }

    /**
     * Saves the given MPF V2 Message to s3 using mpf s3 client.
     *
     * @param messagePayloadJson message payload json to store in s3
     * @param s3MessageKey       file key where message will be stored in s3
     * @param mpfs3Client        the mpf s3 client
     * @return full s3 key of the object that was stored
     */
    public Single<String> saveMPFMessageToS3(String messagePayloadJson,
                                             String s3MessageKey,
                                             MPFS3Client mpfs3Client) {
        Timer.Sample sample = Timer.start();
        return mpfs3Client.putObjectAsBytes(s3MessageKey, messagePayloadJson.getBytes())
                .doOnEvent((resp, ex) -> sample.stop(s3WriteMetricTimer))
                .map(ign -> s3MessageKey);
    }

    /**
     * Saves the given MPF V2 Message to s3 using worldview S3 client.
     *
     * @param messagePayloadJson           message payload json to store in s3
     * @param ownerId                      owner id of the message
     * @param messageProcessingId          message processing ID
     * @param messageProcessingStartedTime UTC time that message processing was started
     * @param dataspace                    dataspace of the message
     * @param clientRx                     Worldview S3 Client
     * @param isUpdate                     True if updating an existing s3 message file. False, if saving a new s3 file.
     * @return full s3 key of the object that was stored
     */
    public Single<String> saveMPFMessageToS3(String messagePayloadJson,
                                             String ownerId,
                                             String messageProcessingId,
                                             long messageProcessingStartedTime,
                                             String dataspace,
                                             boolean isUpdate,
                                             S3ClientRx clientRx) {
        Timer.Sample sample = Timer.start();
        String publishedDate = getDateFromEpochTime(messageProcessingStartedTime);
        String fullKey = generateKeyForS3ClientRx(messageProcessingId, ownerId, publishedDate);
        return (isUpdate
                ? clientRx.updateUnmodeledObjectAsBytes(S3TypeEnum.STATIC, fullKey, messagePayloadJson.getBytes())
                : clientRx.putUnmodeledObjectAsBytes(S3TypeEnum.STATIC, fullKey, messagePayloadJson.getBytes()))
                .doOnEvent((resp, ex) -> sample.stop(s3WriteMetricTimer))
                .map(ign -> MPFS3Client.generateKeyV2(messageProcessingId, ownerId, publishedDate, dataspace));
    }

    /**
     * For a given list of presignedUrls, copy each to MPF S3 locations and return an updated payload string
     *
     * @param sourcePresignedUrlFieldNames Field names containing presigned urls to copy
     * @param payload                      Message payload to update with destination MPF S3 locations
     * @param messageProcessingId          Message processing id of message containing presignedUrls to copy.
     * @param ownerId                      Owner id of message containing presignedUrls to copy.
     * @param messageProcessingStartedTime Message processing started time of message containing presignedUrls to copy.
     * @param dataspace                    Dataspace of message containing presignedUrls to copy.
     * @param clientRx                     Worldview S3 client
     * @return Json encoded payload string updated with the destination s3 keys where each presigned url was copied.
     */
    public Single<String> copyPresignedUrlsToMPFS3Location(List<String> sourcePresignedUrlFieldNames,
                                                           HashMap<String, Object> payload,
                                                           String messageProcessingId,
                                                           String ownerId, long messageProcessingStartedTime,
                                                           String dataspace, S3ClientRx clientRx) {
        return Completable.mergeDelayError(sourcePresignedUrlFieldNames.stream().map(sourcePresignedUrlFieldName -> {
            String destinationS3FileKeyRelative = generateDestinationS3KeyForPresignedUrl(sourcePresignedUrlFieldName,
                    messageProcessingId);
            String destinationS3ClientKeyRelative = generateKeyForS3ClientRx(destinationS3FileKeyRelative, ownerId,
                    getDateFromEpochTime(messageProcessingStartedTime));
            String destinationS3FileFullKey = generateS3KeyForV2Message(destinationS3FileKeyRelative, ownerId,
                    messageProcessingStartedTime, dataspace);
            String[] fieldPath = sourcePresignedUrlFieldName.split(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR));
            String presignedUrlFieldName = fieldPath[fieldPath.length - 1];
            HashMap<String, Object> nestedObjectWithField = getNestedObjectContainingFieldName(fieldPath, payload);
            String presignedUrl = (String) nestedObjectWithField.get(presignedUrlFieldName);
            return clientRx.copyPresignedURLObject(presignedUrl, S3TypeEnum.STATIC, destinationS3ClientKeyRelative)
                    .map(ign -> nestedObjectWithField.put(presignedUrlFieldName, destinationS3FileFullKey))
                    .ignoreElement()
                    .onErrorResumeNext(err -> Completable.error(new MPFBadRequestException("Failed to copy presignedUrl"
                            + " " + presignedUrl + " for payload field " + sourcePresignedUrlFieldName, err)));
        }).collect(Collectors.toList())).andThen(Single.defer(() -> Single.just(Json.encode(payload))));
    }

    /**
     * For a given list of presignedUrls, copy each to MPF S3 locations and return an updated payload string
     *
     * @param sourcePresignedUrlFieldNames Field names containing presigned urls to copy
     * @param payload                      Message payload to update with destination MPF S3 locations
     * @param destinationS3MessageKey      Full S3 key of message containing presignedUrls to copy
     * @param ownerId                      Owner id of message containing presignedUrls to copy
     * @param mpfS3Client                  MPF S3 client
     * @return Json encoded payload string updated with the destination s3 keys where each presigned url was copied.
     */
    public Single<String> copyPresignedUrlsToMPFS3Location(List<String> sourcePresignedUrlFieldNames,
                                                           HashMap<String, Object> payload,
                                                           String destinationS3MessageKey,
                                                           String ownerId,
                                                           MPFS3Client mpfS3Client) {
        return Completable.mergeDelayError(sourcePresignedUrlFieldNames.stream().map(sourcePresignedUrlFieldName -> {
            String destinationS3FileKey = generateDestinationS3KeyForPresignedUrl(sourcePresignedUrlFieldName,
                    destinationS3MessageKey);
            String[] fieldPath = sourcePresignedUrlFieldName.split(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR));
            String presignedUrlFieldName = fieldPath[fieldPath.length - 1];
            HashMap<String, Object> nestedObjectWithField = getNestedObjectContainingFieldName(fieldPath, payload);
            String presignedUrl = (String) nestedObjectWithField.get(presignedUrlFieldName);
            return mpfS3Client.copyPresignedUrl(presignedUrl, destinationS3FileKey, ownerId)
                    .map(ign -> nestedObjectWithField.put(presignedUrlFieldName, destinationS3FileKey))
                    .ignoreElement()
                    .onErrorResumeNext(err -> Completable.error(new MPFBadRequestException("Failed to copy presignedUrl"
                            + " " + presignedUrl + " for payload field " + sourcePresignedUrlFieldName, err)));
        }).collect(Collectors.toList())).andThen(Single.defer(() -> Single.just(Json.encode(payload))));
    }

    /**
     * Generate the S3 key of the destination file for copying the presigned url.
     *
     * @param presignedUrlFieldName Field name containing a presigned url. Fields separated by "."
     * @param s3MessageKey          S3 key of message to associate presigned url with. Will prefix destination s3 file.
     * @return S3 key of copy destination for the presignedUrl with the given field name.
     */
    private static String generateDestinationS3KeyForPresignedUrl(String presignedUrlFieldName,
                                                                  String s3MessageKey) {
        return String.format("%s-%s", s3MessageKey, presignedUrlFieldName
                .replaceAll(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR), Pattern.quote(S3_CLASS_SEPARATOR)));
    }

    /**
     * Get a sub-object of the given payload with the last fieldPath entry as a field.
     * // TODO fix method/description
     * @param fieldPath List of fields to get to a particular payload field. First entry is payload schema name.
     *                  Last entry is the field name.
     * @param payload   Payload to get the nested object of
     * @return Sub-object of payload referenced by second-to-last entry of given field path
     */
    // TODO unit test that error on bad state will be caught by providing running op on same objects, but different field values.
    private static HashMap<String, Object> getNestedObjectContainingFieldName(String[] fieldPath,
                                                                              HashMap<String, Object> payload) {
        AtomicReference<Object> currentValue = new AtomicReference<>(payload);
        // Skip first and last elements
        Arrays.stream(fieldPath).skip(1).limit(fieldPath.length - 2).forEach(field ->
                currentValue.set(((HashMap<String, Object>) currentValue.get()).get(field)));
        return (HashMap<String, Object>) currentValue.get();
    }

    /**
     * Copy a file with the given presignedUrl to a MPF S3 location based on the location of the message
     *
     * @param sourcePresignedUrl          Presigned Url of file to copy
     * @param presignedUrlParentKey       Concatenation of parent fields for the presignedUrl field to copy TODO change
     * @param presignedUrlFieldName       Name of field containing presignedUrl
     * @param fullDestinationS3MessageKey Full s3 key of message whose payload contains the presignedUrl to copy TODO maybe change name
     * @param mpfs3Client                 MPF S3 client
     * @return Destination s3 key of copied presigned url
     */
    public Single<String> copyPresignedUrlToMPFS3Location(String sourcePresignedUrl,
                                                          String presignedUrlParentKey,
                                                          String presignedUrlFieldName,
                                                          String fullDestinationS3MessageKey,
                                                          String ownerId,
                                                          MPFS3Client mpfs3Client) {
        // TODO reconsider method and parameter names
        String destinationS3Key = generateDestinationS3KeyForPresignedUrl(presignedUrlParentKey,
                presignedUrlFieldName, fullDestinationS3MessageKey);
        return mpfs3Client.copyPresignedUrl(sourcePresignedUrl, destinationS3Key, ownerId)
                .map(ign -> destinationS3Key);
    }

    /**
     * Generate destination s3 key for copying a presigned url
     * @param presignedUrlParentKey Parent key of field containing presigned url to copy
     * @param presignedUrlFieldName Name of field containing presigned url to copy
     * @param s3MessageKey          S3 key of message to associate presigned url with. Will prefix destination s3 file.
     * @return S3 key of copy destination for the presignedUrl with the given field name.
     */
    private static String generateDestinationS3KeyForPresignedUrl(String presignedUrlParentKey,
                                                                  String presignedUrlFieldName,
                                                                  String s3MessageKey) {
        return String.format("%s-%s-%s", s3MessageKey, presignedUrlParentKey, presignedUrlFieldName);
    }

    /**
     * Generate the s3 key that a v2 message will reference and be stored at.
     *
     * @param messageProcessingId          Message processing id of message.
     * @param ownerId                      owner id partition where message is stored.
     * @param messageProcessingStartedTime Message processing started time of message.
     * @param dataspace                    dataspace partition where message is stored.
     * @return The s3 key of the message that can be used with the s3ClientRx or extended for use with MPFS3Client.
     */
    public static String generateS3KeyForV2Message(String messageProcessingId, String ownerId,
                                                   long messageProcessingStartedTime, String dataspace) {
        return MPFS3Client.generateKeyV2(messageProcessingId, ownerId,
                getDateFromEpochTime(messageProcessingStartedTime), dataspace);
    }

    /**
     * Get the UTC date in yyyyMMdd format for the given epoch millisecond time.
     *
     * @param epochTime milliseconds from epoch to get date for.
     * @return UTC date for given epoch time.
     */
    protected static String getDateFromEpochTime(long epochTime) {
        Date publishedDate = Date.from(Instant.ofEpochMilli(epochTime));
        DateFormat dateFormat = new SimpleDateFormat("yyyyMMdd");
        dateFormat.setTimeZone(TimeZone.getTimeZone(UTC_TIMEZONE_ID));
        return dateFormat.format(publishedDate);
    }

    /**
     * Creates the s3 client. MPF V1 Impl.
     *
     * @param contextReqs          Required objects to create a context
     * @param kafkaMessageInternal Kafka message containing s3 metadata and header info.
     * @return single of s3 client
     */
    private Single<S3ClientRx> getS3Client(MPFContextReqsCarrier contextReqs,
                                           MPFKafkaMessageInternal kafkaMessageInternal) {
        HeadersInternalRequestHeaderV2 requestHeaderV2 = MessageUtils.getHeadersFromMessage(kafkaMessageInternal,
                moduleContext);
        DNPMessageHeaderInternal headerInternal = getMessageHeaderInternalForS3Client(
                kafkaMessageInternal.getDnpMessageHeaderInternal());
        return getS3Client(contextReqs, requestHeaderV2, headerInternal);
    }

    /**
     * Creates the s3 client. MPF V2 Impl.
     *
     * @param contextReqs Required objects to create a context
     * @param message     MPF Message V2
     * @return single of s3 client
     */
    public Single<S3ClientRx> getS3Client(MPFContextReqsCarrier contextReqs,
                                          Message message) {
        HeadersInternalRequestHeaderV2 requestHeaderV2 = message.getContext().getHeaders();
        DNPMessageHeaderInternal messageHeaderInternal = MessageUtils
                .createDNPMessageHeader(message.getContext().getHeaders());
        return getS3Client(contextReqs, requestHeaderV2, messageHeaderInternal);
    }

    /**
     * Creates the s3 client.
     *
     * @param contextReqs           Required objects to create a context
     * @param requestHeaderV2       Request Headers V2
     * @param messageHeaderInternal Message Header Internal
     * @return single of s3 client
     */
    private Single<S3ClientRx> getS3Client(MPFContextReqsCarrier contextReqs,
                                           HeadersInternalRequestHeaderV2 requestHeaderV2,
                                           DNPMessageHeaderInternal messageHeaderInternal) {
        return TLAuthzTokenFactory.getInstance().getTokenClient(
                        DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                                .withLogger(contextLogger)
                                .withModuleContext(moduleContext)
                                .withHeader(requestHeaderV2)
                                .withVaultKeyLoader(contextReqs.getVaultKeyLoader())
                                .withPrefixLookupManager(contextReqs.getPrefixLookupManager())
                                .withPolicyVerifier(contextReqs.getPolicyVerifier()))
                .map(tokenClient -> new S3ClientRxBuilder()
                        .withVertx(vertx)
                        .withModuleContext(moduleContext)
                        .withDnpHeaderData(DnpHeaderDataAdapter
                                .from(getMessageHeaderInternalForS3Client(messageHeaderInternal)))
                        .withContextLogger(contextLogger)
                        // TODO (TLNK-22453): create a policyClient and a tokenClient once MPF Authz support is
                        //  available
                        .withPolicyClientRx(getPolicyClient())
                        .withWvAccessControls(WvAccessControls.create(tokenClient,
                                moduleContext.isLinking(),
                                moduleContext.getLinkingOff(),
                                contextLogger,
                                true)))
                .map(bldr -> new S3ClientRxFactory(bldr).createClient());
    }

    /**
     * Creates a copy of the DNPMessageHeaderInternal with the MPF_SYSTEM_NAME,
     * to be used for storing/retrieving messages from S3.
     * Does not affect the original object, to maintain the correct app name on the message itself.
     *
     * @param messageHeaderInternal Header to copy and update.
     * @return Copy of header with "mpf-system" app name.
     */
    private DNPMessageHeaderInternal getMessageHeaderInternalForS3Client(
            DNPMessageHeaderInternal messageHeaderInternal) {
        return messageHeaderInternal.clone().withPublishingAppName(MPF_SYSTEM_NAME);
    }

    /**
     * Create policy client for MPF, this method is temporary before AnthZ support will be enabled for MPF in SDK 2.7
     * // TODO (TLNK-22453): create policy client by using token once MPF Authz support is available
     *
     * @return policy client
     */
    private PolicyClientRx getPolicyClient() {
        return new PolicyClientRx() {

            @Override
            public Single<Boolean> verify(String policyName) {
                return Single.just(false);
            }

            @Override
            public Single<Boolean> verify(String policyName, com.tracelink.dnp.utils.parser.JsonObject jsonObject) {
                return Single.just(false);
            }

            @Override
            public Single<JsonObject> evaluate(String policyName) {
                return Single.just(new JsonObject());
            }

            @Override
            public Single<JsonObject> evaluate(String policyName, JsonObject data) {
                return Single.just(new JsonObject());
            }
        };
    }
}
