/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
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
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.utils.exceptions.DecodeException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicInteger;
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
    public static final String UTC_TIMEZONE_ID = "Etc/UTC";
    public static final String S3_CLASS_SEPARATOR = "-";
    private final ContextLogger contextLogger;
    private final ModuleContext moduleContext;
    private final Vertx vertx;
    private final Timer s3ReadMetricTimer;
    private final Timer s3WriteMetricTimer;
    private final Timer s3CopyPayloadTimer;
    private final Timer s3GeneratePresignedUrlTimer;
    private final Timer getObjectAttributesTimer;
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
        this.moduleContext = moduleContext;
        this.contextLogger = contextLogger;
        this.vertx = vertx;

        //Metrics
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        s3ReadMetricTimer = metricRegistry.timer(MPFKafkaConsumer.class, "s3.read.request.latency");
        s3WriteMetricTimer = metricRegistry.timer(MPFKafkaConsumer.class, "s3.write.request.latency");
        s3CopyPayloadTimer = metricRegistry.timer(this.getClass(), "s3.payload.copy");
        s3GeneratePresignedUrlTimer = metricRegistry.timer(this.getClass(), "s3.generatePresignedUrl");
        getObjectAttributesTimer = metricRegistry.timer(this.getClass(), "s3.getObjectAttributes");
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
     * @return Single of get object response containing json string of object retrieved from s3
     */
    public Single<ResponseBytes<GetObjectResponse>> getMPFMessageFromS3(String s3ObjectId,
                                                                        String ownerId,
                                                                        String dataspace,
                                                                        long messageProcessingStartedTime,
                                                                        MPFS3Client mpfs3Client) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> mpfs3Client.readV2MessageFromS3(s3ObjectId, ownerId,
                                getDateFromEpochTime(messageProcessingStartedTime), dataspace)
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
     * @param mpfs3Client                  the mpf s3 client
     * @param messageLogger                logger from the message being processed
     * @return json string of object retrieved from s3
     */
    public Single<String> getMPFMessageFromS3(String s3ObjectId,
                                              String ownerId,
                                              String dataspace,
                                              long messageProcessingStartedTime,
                                              String s3VersionId,
                                              MPFS3Client mpfs3Client,
                                              ContextLogger messageLogger) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> {
                    String publishedDate = getDateFromEpochTime(messageProcessingStartedTime);
                    return mpfs3Client.readV2MessageFromS3(s3ObjectId, ownerId, publishedDate, dataspace, s3VersionId)
                            .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer))
                            .map(responseBytes -> {
                                String responseString = new String(responseBytes.asByteArray());
                                messageLogger.debug(() -> "Response string from s3: " + MessageUtils
                                        .censorAuthZToken(responseString));
                                return responseString;
                            });
                });
    }

    /**
     * Retrieves the latest version of an MPF V2 Message from s3.
     *
     * @param s3MessageKey  full s3 key of object to get
     * @param mpfs3Client   the mpf s3 client
     * @param messageLogger logger from the message being processed
     * @return json string of object retrieved from s3
     */
    public Single<String> getMPFMessageFromS3(String s3MessageKey,
                                              MPFS3Client mpfs3Client,
                                              ContextLogger messageLogger) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> mpfs3Client.readV2MessageFromS3(s3MessageKey)
                        .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer)))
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
     * @param mpfs3Client   the mpf s3 client
     * @param messageLogger logger from the message being processed
     * @return json string of object retrieved from s3
     */
    public Single<String> getMPFMessageFromS3(String s3MessageKey,
                                              String s3VersionId,
                                              MPFS3Client mpfs3Client,
                                              ContextLogger messageLogger) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> mpfs3Client.readV2MessageFromS3(s3MessageKey, s3VersionId)
                        .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer)))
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
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> {
                    String publishedDate = getDateFromEpochTime(messageProcessingStartedTime);
                    String fullKey = generateKeyForS3ClientRx(s3ObjectId, ownerId, publishedDate);
                    return s3Client.getUnmodeledObjectAsBytes(S3TypeEnum.STATIC, fullKey)
                            .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer))
                            .switchIfEmpty(Single.error(new RuntimeException("Failed to read file with key " + fullKey
                                    + " from s3.")))
                            .map(messageBytes -> new String(messageBytes, StandardCharsets.UTF_8))
                            .doOnSuccess(responseString -> logger.debug(() -> "Response string from s3: " + MessageUtils
                                    .censorAuthZToken(responseString)));
                });
    }


    /**
     * Retrieves the latest version of an MPF V2 Message from s3 transfer bucket
     *
     * @param s3MessageKey  full s3 key of object to get
     * @param mpfs3Client   the mpf s3 client
     * @param messageLogger logger from the message being processed
     * @return json string of object retrieved from s3
     */
    public static Single<String> getMPFMessageFromS3Transfer(String s3MessageKey,
                                                             MPFS3Client mpfs3Client,
                                                             ContextLogger messageLogger) {
        return mpfs3Client.readV2MessageFromS3Transfer(s3MessageKey)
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
     * @param messageStackEntry            Stack entry corresponding to message to get from s3
     * @param updatedMessageContextHeaders Updated headers from current message to use for ownerId/dataspace defaults
     * @param getLatestVersion             False to get the version specified on stack entry. True to get the latest.
     * @param mpfS3Client                  the mpf s3 client
     * @param messageLogger                the logger from message being processed
     * @return decoded message object retrieved from s3 updated with the version that was retrieved
     */
    public Single<Message> getAndDecodeS3File(MessageStackEntry messageStackEntry,
                                              HeadersInternalRequestHeaderV2 updatedMessageContextHeaders,
                                              boolean getLatestVersion, MPFS3Client mpfS3Client,
                                              ContextLogger messageLogger) {
        Single<Message> decodedMessage;
        if (getLatestVersion) {
            decodedMessage = getMPFMessageFromS3(messageStackEntry.getMessageProcessingId(),
                    messageStackEntry.getOwnerId(updatedMessageContextHeaders.getContext().getOwnerId()),
                    messageStackEntry.getDataspace(updatedMessageContextHeaders.getDataspace()),
                    messageStackEntry.getMessageProcessingStartedTime(), mpfS3Client)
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
                    messageStackEntry.getS3VersionId(), mpfS3Client, messageLogger)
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
     * @param mpfS3Client                  the mpf s3 client
     * @param messageLogger                the logger from message being processed
     * @return decoded message object retrieved from s3
     */
    public Single<Message> getAndDecodeS3File(String s3ObjectId, long messageProcessingStartedTime,
                                              String ownerId, String dataspace, String s3VersionId,
                                              MPFS3Client mpfS3Client, ContextLogger messageLogger) {
        return getMPFMessageFromS3(s3ObjectId, ownerId, dataspace,
                messageProcessingStartedTime, s3VersionId, mpfS3Client, messageLogger)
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
     * Retrieves the specified version of an MPF V2 Message from s3.
     *
     * @param s3MessageKey  full s3 key of message to get from s3
     * @param s3VersionId   s3 version id of message object to get from s3
     * @param mpfS3Client   the mpf s3 client
     * @param messageLogger the logger from message being processed
     * @return json string of object retrieved from s3
     */
    public Single<Message> getAndDecodeS3File(String s3MessageKey, String s3VersionId, MPFS3Client mpfS3Client,
                                              ContextLogger messageLogger) {
        return getMPFMessageFromS3(s3MessageKey, s3VersionId, mpfS3Client, messageLogger)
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
     * Saves the given MPF V2 Message to s3 static bucket using mpf s3 client and updates message with new version id.
     *
     * @param message      message to store in s3
     * @param s3MessageKey file key where message will be stored in s3
     * @param mpfs3Client  the mpf s3 client
     * @return full s3 key and version id of the object that was stored
     */
    public Single<String> saveMPFMessageToS3(Message message, String s3MessageKey, MPFS3Client mpfs3Client) {
        return saveMPFMessageToS3(message, s3MessageKey, mpfs3Client, S3TypeEnum.STATIC);
    }

    /**
     * Saves the given MPF V2 Message to s3 using mpf s3 client and updates the message with new version id.
     *
     * @param message      message to store in s3
     * @param s3MessageKey file key where message will be stored in s3
     * @param mpfs3Client  the mpf s3 client
     * @param s3TypeEnum   type of bucket where message will be stored
     * @return full s3 key of the object that was stored
     */
    private Single<String> saveMPFMessageToS3(Message message, String s3MessageKey, MPFS3Client mpfs3Client,
                                              S3TypeEnum s3TypeEnum) {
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
     * Saves the given MPF V2 Message to s3 using worldview S3 client in static bucket
     * and updates the message with new version id.
     *
     * @param message                      message to store in s3
     * @param ownerId                      owner id of the message
     * @param messageProcessingId          message processing ID
     * @param messageProcessingStartedTime UTC time that message processing was started
     * @param dataspace                    dataspace of the message
     * @param messageExists                True if message exists, null if unknown, false if does not already exist.
     * @param clientRx                     Worldview S3 Client
     * @return full s3 key of the object that was stored
     */
    public Single<String> saveMPFMessageToS3(Message message,
                                             String ownerId,
                                             String messageProcessingId,
                                             long messageProcessingStartedTime,
                                             String dataspace,
                                             Boolean messageExists,
                                             S3ClientRx clientRx) {
        return saveMPFMessageToS3Bucket(message, ownerId, messageProcessingId, messageProcessingStartedTime, dataspace,
                messageExists, clientRx, S3TypeEnum.STATIC);
    }

    /**
     * Saves the given MPF V2 Message to s3 using worldview S3 client in transfer bucket
     * and updates the message with new version id.
     *
     * @param message                      message to store in s3
     * @param ownerId                      owner id of the message
     * @param messageProcessingId          message processing ID
     * @param messageProcessingStartedTime UTC time that message processing was started
     * @param dataspace                    dataspace of the message
     * @param messageExists                True if message exists, null if unknown, false if does not already exist.
     * @param clientRx                     Worldview S3 Client
     * @return full s3 key and version id of the object that was stored
     */
    public Single<String> saveMPFMessageToS3Transfer(Message message,
                                                     String ownerId,
                                                     String messageProcessingId,
                                                     long messageProcessingStartedTime,
                                                     String dataspace,
                                                     Boolean messageExists,
                                                     S3ClientRx clientRx) {
        return saveMPFMessageToS3Bucket(message, ownerId, messageProcessingId, messageProcessingStartedTime, dataspace,
                messageExists, clientRx, S3TypeEnum.TRANSFER);
    }

    private Single<String> saveMPFMessageToS3Bucket(Message message,
                                                    String ownerId,
                                                    String messageProcessingId,
                                                    long messageProcessingStartedTime,
                                                    String dataspace,
                                                    Boolean messageExists,
                                                    S3ClientRx clientRx,
                                                    S3TypeEnum bucket) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> {
                    String publishedDate = getDateFromEpochTime(messageProcessingStartedTime);
                    String fullKey = generateKeyForS3ClientRx(messageProcessingId, ownerId, publishedDate);
                    return com.tracelink.dnp.utils.parser.Json.encode(message).toSingle().flatMap(messagePayloadJson ->
                            (Objects.isNull(messageExists)
                                    ? clientRx.doesObjectExist(bucket, fullKey)
                                    : Single.just(messageExists))
                                    .flatMap(isUpdate -> isUpdate
                                            ? clientRx.updateUnmodeledObjectAsBytes(bucket, fullKey,
                                            messagePayloadJson.getBytes())
                                            : clientRx.putUnmodeledObjectAsBytes(bucket, fullKey,
                                            messagePayloadJson.getBytes()))
                                    .doOnEvent((resp, ex) -> sample.stop(s3WriteMetricTimer))
                                    .map(resp -> {
                                        message.setS3VersionId(resp.versionId());
                                        return MPFS3Client.generateKeyV2(messageProcessingId, ownerId,
                                                publishedDate, dataspace, bucket);
                                    }));
                });
    }

    /**
     * Saves the given MPF V2 Message to s3 transfer bucket using mpf s3 client and updates message with new version id.
     *
     * @param message     message to store in s3 transfer bucket
     * @param mpfs3Client the mpf s3 client
     * @return full s3 key of the object that was stored
     */
    public Single<String> saveMPFMessageToTransferS3(Message message, MPFS3Client mpfs3Client) {
        return saveMPFMessageToS3(message, generateS3KeyForV2Message(message.getMessageProcessingId(),
                message.getContext().getHeaders().getContext().getOwnerId(),
                message.getMessageProcessingStartedTime(),
                message.getContext().getHeaders().getDataspace(),
                S3TypeEnum.TRANSFER),
                mpfs3Client, S3TypeEnum.TRANSFER);
    }

    /**
     * For a given list of presignedUrls, copy each to MPF S3 locations and return an updated payload string
     *
     * @param sourcePresignedUrlFieldpaths Field names containing presigned urls to copy
     * @param payload                      Message payload to update with destination MPF S3 locations
     * @param payloadSchemaName            Payload schema name of payload to update
     * @param message                      Message to copy pre-signed URLs for
     * @param clientRx                     Worldview S3 client
     * @param logger                       ContextLogger
     * @return Json encoded payload string updated with the destination s3 keys where each presigned url was copied.
     */
    public Single<String> copyPresignedUrlsToMPFS3Location(List<String> sourcePresignedUrlFieldpaths,
                                                           Map<String, Object> payload,
                                                           String payloadSchemaName,
                                                           Message message, S3ClientRx clientRx,
                                                           ContextLogger logger) {
        return Observable.fromIterable(sourcePresignedUrlFieldpaths).flatMapCompletable(sourcePresignedUrlFieldName -> {
            Timer.Sample sample = Timer.start();
            return Completable.defer(() -> copyPresignedUrlToMPFS3Location(sourcePresignedUrlFieldName, payload,
                            payloadSchemaName, message, clientRx, logger))
                    .doOnEvent((resp) -> sample.stop(s3CopyPayloadTimer));
        }).andThen(Single.defer(() -> Single.just(Json.encode(payload))));
    }

    /**
     * For a given list of presignedUrls, copy each to MPF S3 locations and return an updated payload string
     *
     * @param sourcePresignedUrlFieldNames Field names containing presigned urls to copy
     * @param payload                      Message payload to update with destination MPF S3 locations
     * @param payloadSchemaName            Payload schema name of payload to update
     * @param message                      message to udpate
     * @param mpfS3Client                  MPF S3 client
     * @param logger                       ContextLogger
     * @return Completable
     */
    public Completable copyPresignedUrlsToMPFS3Location(List<String> sourcePresignedUrlFieldNames,
                                                        Map<String, Object> payload,
                                                        String payloadSchemaName,
                                                        Message message,
                                                        MPFS3Client mpfS3Client, ContextLogger logger) {
        return Observable.fromIterable(sourcePresignedUrlFieldNames).flatMapCompletable(sourcePresignedUrlFieldName -> {
            Timer.Sample sample = Timer.start();
            boolean isResponse = message.getMessageClass().isResponse
                    || message.getMessageClass() == MPFMessageClass.ERROR_RESPONSE;
            return copyPresignedUrlToMPFS3LocationIfNeeded(sourcePresignedUrlFieldName, payload, payloadSchemaName,
                            message, mpfS3Client, logger, message.getMessageClass().isResponse
                            || message.getMessageClass().equals(MPFMessageClass.ERROR_RESPONSE))
                    .doOnEvent((resp) -> sample.stop(s3CopyPayloadTimer));
        });
    }

    /**
     * For a given list of presignedUrls, copy each to MPF S3 locations and return an updated payload string
     *
     * @param sourcePresignedUrlFieldNames Field names containing presigned urls to copy
     * @param payload                      Message payload to update with destination MPF S3 locations
     * @param payloadSchemaName            Payload schema name of payload to update
     * @param mpfS3Client                  MPF S3 client
     * @param logger                       ContextLogger
     * @param originalMessage              original message in error
     * @return Completable
     */
    public Completable copyPresignedUrlsToMPFS3TransferLocation(List<String> sourcePresignedUrlFieldNames,
                                                        Map<String, Object> payload,
                                                        String payloadSchemaName,
                                                        MPFS3Client mpfS3Client,
                                                        ContextLogger logger, Message originalMessage) {
        return Observable.fromIterable(sourcePresignedUrlFieldNames).flatMapCompletable(sourcePresignedUrlFieldName -> {
            Timer.Sample sample = Timer.start();
            return copyPresignedUrlToMPFS3TransferLocation(sourcePresignedUrlFieldName, payload, payloadSchemaName,
                    originalMessage, mpfS3Client, logger, originalMessage.getMessageClass().isResponse
                            || originalMessage.getMessageClass().equals(MPFMessageClass.ERROR_RESPONSE))
                    .doOnEvent((resp) -> sample.stop(s3CopyPayloadTimer));
        });
    }

    /**
     * Copy a presignedUrl to its MPF S3 location and update the payload's presigned url field with the new location
     *
     * @param sourcePresignedUrlFieldPath    Field path containing presigned url to copy
     * @param payload                        Message payload to update with destination MPF S3 location
     * @param payloadSchemaName              Payload schema name of payload to update
     * @param message                        Message to copy pre-signed URLs for
     * @param clientRx                       Worldview S3 client
     * @param logger                         ContextLogger
     * @return Json encoded payload string updated with the destination s3 keys where each presigned url was copied.
     */
    private Completable copyPresignedUrlToMPFS3Location(String sourcePresignedUrlFieldPath,
                                                        Map<String, Object> payload,
                                                        String payloadSchemaName,
                                                        Message message,
                                                        S3ClientRx clientRx, ContextLogger logger) {
        return Single.fromCallable(Timer::start)
                .flatMapCompletable(sample -> {
                    List<String> fields = Arrays.stream(sourcePresignedUrlFieldPath
                                    .split(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR)))
                            .collect(Collectors.toList());
                    return getUrlValueAndReplaceWithUri(fields, sourcePresignedUrlFieldPath, payload,
                            MultiRegionMessageUtils.isOutgoingMessageMultiRegion(message)
                                    ? message.determineS3MessageKey()
                                    .replace(S3TypeEnum.STATIC.toString().toLowerCase(),
                                            S3TypeEnum.TRANSFER.toString().toLowerCase())
                                    : message.getS3MessageKey(), -1, logger,
                            DeciderMessageUtils.isResponseOrErrorMessageClass(message.getMessageClass()), false,
                                Optional.of(message), null)
                            .flatMapCompletable(presignedUrls -> Observable.fromIterable(presignedUrls)
                                    .flatMapSingle(pair -> {
                                        String fileName = generateDestinationS3KeyForPresignedUrl(pair.getLeft(),
                                                message.getMessageProcessingId(), false);
                                        String destinationKey = generateKeyForS3ClientRx(fileName,
                                                message.getContext().getHeaders().getContext().getOwnerId(),
                                                getDateFromEpochTime(message.getMessageProcessingStartedTime()));
                                        return Single.defer(() -> clientRx.copyPresignedURLObject(pair.getRight(),
                                                        S3TypeEnum.STATIC, destinationKey))
                                                .flatMap(putObjectResponse -> MultiRegionMessageUtils
                                                        .isOutgoingMessageMultiRegion(message)
                                                        ? clientRx.copyPresignedURLObject(pair.getRight(),
                                                        S3TypeEnum.TRANSFER, destinationKey)
                                                        : Single.just(putObjectResponse));
                                    }).ignoreElements())
                            .doOnEvent((disp) -> sample.stop(s3GeneratePresignedUrlTimer));
                }).onErrorResumeNext(err -> Completable.error(new MPFBadRequestException(String.format(
                        PRESIGNED_URL_COPY_FAILED, sourcePresignedUrlFieldPath, payloadSchemaName),
                        err)));
    }

    /**
     * Copy a presignedUrl to its MPF S3 location and update the payload's presigned url field with the new location
     * If the presignedUrl already exists in an MPF S3 location, the URI will be parsed from the URL and used.
     *
     * @param sourcePresignedUrlFieldPath Field name containing presigned url to copy
     * @param payload                     Message payload to update with destination MPF S3 location
     * @param payloadSchemaName           Payload schema name of payload to update
     * @param message                     message to update
     * @param mpfS3Client                 MPF S3 client
     * @param logger                      ContextLogger
     * @param isResponse                  Indicate whether files are being copied for a response message
     * @param message                     Message to copy URLs for
     * @return Json encoded payload string updated with the destination s3 keys where each presigned url was copied.
     */
    private Completable copyPresignedUrlToMPFS3LocationIfNeeded(String sourcePresignedUrlFieldPath,
                                                                Map<String, Object> payload,
                                                                String payloadSchemaName, Message message,
                                                                MPFS3Client mpfS3Client,
                                                                ContextLogger logger, boolean isResponse) {
        return Single.fromCallable(() -> Arrays.stream(sourcePresignedUrlFieldPath
                        .split(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR))).collect(Collectors.toList()))
                .flatMapMaybe(fields -> getUrlValueAndReplaceWithUri(fields, sourcePresignedUrlFieldPath, payload,
                        MultiRegionMessageUtils.isOutgoingMessageMultiRegion(message)
                                ? message.determineS3MessageKey()
                                .replace(S3TypeEnum.STATIC.toString().toLowerCase(),
                                        S3TypeEnum.TRANSFER.toString().toLowerCase())
                                : message.getS3MessageKey(), -1, logger, isResponse, false,
                        Optional.of(message), mpfS3Client))
                .flatMapCompletable(presignedUrls -> Observable.fromIterable(presignedUrls)
                        .flatMapCompletable(pair -> mpfS3Client.copyPresignedUrl(pair.getRight(),
                                generateDestinationS3KeyForPresignedUrl(pair.getLeft(),
                                        message.getS3MessageKey(), isResponse),
                                message.getContext().getPublishingOwnerId(), false)
                                .map(contentLength -> {
                                    message.increaseTotalMessageSize(contentLength);
                                    return message.getS3MessageKey();
                                })
                                .flatMap(putObjectResponse
                                        -> MultiRegionMessageUtils.isOutgoingMessageMultiRegion(message)
                                ? mpfS3Client.copyPresignedUrl(pair.getRight(),
                                generateDestinationS3KeyForPresignedUrl(pair.getLeft(),
                                        message.createS3TransferMessageKeyForSelf(), isResponse),
                                message.getContext().getPublishingOwnerId(), true)
                                                .map(contentLength -> {
                                                    message.increaseTotalMessageSize(contentLength);
                                                    return message.getS3MessageKey();
                                                })
                                : Single.just(putObjectResponse)).ignoreElement()))
                .onErrorResumeNext(err -> Completable.error(new MPFBadRequestException(String.format(
                        PRESIGNED_URL_COPY_FAILED, sourcePresignedUrlFieldPath, payloadSchemaName),
                        err)));
    }

    /**
     * Copy a presignedUrl to its MPF S3 location and update the payload's presigned url field with the new location
     * If the presignedUrl already exists in an MPF S3 location, the URI will be parsed from the URL and used.
     *
     * @param sourcePresignedUrlFieldPath Field name containing presigned url to copy
     * @param payload                     Message payload to update with destination MPF S3 location
     * @param payloadSchemaName           Payload schema name of payload to update
     * @param message                     message to update
     * @param mpfS3Client                 MPF S3 client
     * @param logger                      ContextLogger
     * @param isResponse                  Indicate whether files are being copied for a response message
     *
     * @return Json encoded payload string updated with the destination s3 keys where each presigned url was copied.
     */
    private Completable copyPresignedUrlToMPFS3TransferLocation(String sourcePresignedUrlFieldPath,
                                                                Map<String, Object> payload,
                                                                String payloadSchemaName, Message message,
                                                                MPFS3Client mpfS3Client,
                                                                ContextLogger logger, boolean isResponse) {
        return Single.fromCallable(() -> Arrays.stream(sourcePresignedUrlFieldPath
                        .split(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR))).collect(Collectors.toList()))
                .flatMapMaybe(fields -> getUrlValueAndReplaceWithUri(fields, sourcePresignedUrlFieldPath, payload,
                        message.createS3TransferMessageKeyForSelf(), -1, logger, isResponse, true,
                        Optional.of(message), mpfS3Client))
                .flatMapCompletable(presignedUrls -> Observable.fromIterable(presignedUrls)
                        .flatMapCompletable(pair -> mpfS3Client.copyObjectFromUri(S3TypeEnum.STATIC, pair.getRight(),
                                        S3TypeEnum.TRANSFER, generateDestinationS3KeyForPresignedUrl(pair.getLeft(),
                                                message.getS3MessageKey(), isResponse)).ignoreElement()))
                .onErrorResumeNext(err -> Completable.error(new MPFBadRequestException(String.format(
                        PRESIGNED_URL_COPY_FAILED, sourcePresignedUrlFieldPath, payloadSchemaName),
                        err)));
    }

    /**
     * Recursively traverse the payload object to determine  if a pre-signed URL field contains URL(s). If a URL,
     * is found, check if the object is currently in MPF's s3 location. If the file is not in MPF's s3, grab the URL
     * value from the field and replace it with the destinationKey. If the file is already in MPF's s3, replace the URL
     * value with its URI value and return Maybe.empty.
     *
     * @param fieldNames        List of field names representing the path to the field within the payload structure
     *                          (e.g.field with structure {'data': {'nestedObject': {'fieldA': 'pre-signedUrl}}}
     *                          would be represented [data,nestedObject,fieldA]
     * @param fieldPathKey      String representation of the fields path to the fields in the payload structure
     * @param payload           Payload to examine for pre-signed URL fields
     * @param messageKey        S3 Message Key
     * @param index             Index in array if field is contained in an array, else -1
     * @param logger            ContextLogger
     * @param isResponse        Indicate whether this is a response message or not
     * @param isUri             Indicate whether this message contains URIs (true) or URLs (false) to copy
     * @param message           Message
     * @param mpfs3Client       MPF S3 Client
     * @return                  List of pairs of File Name and its pre-signed URL
     *                          if the field contains a pre-signed URLs AND needs to be copied into MPF's s3 location,
     *                          else Maybe.empty. A single field can represent multiple pre-signed URL files if the
     *                          field is contained in an object which is a member of an array, hence why this method
     *                          must return a list.
     */
    private Maybe<List<Pair<String, String>>> getUrlValueAndReplaceWithUri(List<String> fieldNames, String fieldPathKey,
                                                                           Map<String, Object> payload,
                                                                           String messageKey, int index,
                                                                           ContextLogger logger, boolean isResponse,
                                                                           boolean isUri, Optional<Message> message,
                                                                           MPFS3Client mpfs3Client) {
        return Single.fromCallable(fieldNames::isEmpty)
                .flatMapMaybe(isEmpty -> {
                    if (!isEmpty) {
                        Object currentFieldValue = payload.get(fieldNames.get(0));
                        if (currentFieldValue instanceof String) {
                            return generateUrlIfNeeded(fieldNames, fieldPathKey, payload, messageKey, index, logger,
                                    isResponse, isUri, currentFieldValue, message, mpfs3Client);
                        } else {
                            return traverseToFindUrl(fieldNames, fieldPathKey, messageKey, index, logger, isResponse,
                                    isUri, currentFieldValue, message, mpfs3Client);
                        }
                    } else {
                        //No fields to copy
                        return Maybe.empty();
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
     * @param isResponse        Indicate whether this is a response message or not
     * @param isUri             Indicate whether this message contains URIs (true) or URLs (false) to copy
     * @param currentFieldValue Object representing current field inside the array
     * @param message           Message
     * @param mpfs3Client       MPF S3 Client
     * @return List of pairs of File Name and its pre-signed URL
     */
    private Maybe<List<Pair<String, String>>> traverseToFindUrl(List<String> fieldNames, String fieldPathKey,
                                                                String messageKey, int index, ContextLogger logger,
                                                                boolean isResponse, boolean isUri,
                                                                Object currentFieldValue, Optional<Message> message,
                                                                MPFS3Client mpfs3Client) {
        if (currentFieldValue != null && fieldNames.size() > 1) {
            // Further traversing needed
            String previousField = fieldNames.remove(0);
            if (currentFieldValue instanceof ArrayList) {
                return handleArrayField(fieldNames, fieldPathKey, messageKey, index, logger, isResponse, isUri,
                        (ArrayList<Object>) currentFieldValue, previousField, message, mpfs3Client);
            } else {
                logger.debug(() -> "URL not found at level [" + previousField
                        + "] Traversing to next level [" + fieldNames.get(0) + "]");
                return getUrlValueAndReplaceWithUri(fieldNames, fieldPathKey,
                        (Map<String, Object>) currentFieldValue, messageKey, -1,
                        logger, isResponse, isUri, message, mpfs3Client);
            }
        } else {
            // field was null, return empty
            logger.debug(() -> "Field: [" + fieldPathKey + "] is null, ignoring");
            return Maybe.empty();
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
     * @param isResponse        Indicate whether this is a response message or not
     * @param isUri             Indicate whether this message contains URIs (true) or URLs (false) to copy
     * @param currentFieldValue Object representing current field which is an array
     * @param arrayFieldName    Name of field which is an array
     * @return List of pairs of File Name and its pre-signed URL
     */
    private Maybe<List<Pair<String, String>>> handleArrayField(List<String> fieldNames, String fieldPathKey,
                                                               String messageKey, int index, ContextLogger logger,
                                                               boolean isResponse, boolean isUri,
                                                               ArrayList<Object> currentFieldValue,
                                                               String arrayFieldName, Optional<Message> message,
                                                               MPFS3Client mpfs3Client) {
        logger.debug(() -> "Found array at field: " + arrayFieldName);
        String updatedFieldPath = index > -1
                ? updateFieldPathForIndex(fieldNames, fieldPathKey, index)
                : fieldPathKey;
        return traverseArrayToReplaceWithUri(fieldNames, updatedFieldPath,
                currentFieldValue, messageKey, logger, isResponse, isUri, message, mpfs3Client);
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
     * @param isResponse        Indicate whether this is a response message or not
     * @param isUri             Indicate whether this message contains URIs (true) or URLs (false) to copy
     * @param currentFieldValue Object representing current field which is an array
     * @return List of pairs of File Name and its pre-signed URL
     */
    private Maybe<List<Pair<String, String>>> generateUrlIfNeeded(List<String> fieldNames, String fieldPathKey,
                                                                  Map<String, Object> payload, String messageKey,
                                                                  int index, ContextLogger logger, boolean isResponse,
                                                                  boolean isUri, Object currentFieldValue,
                                                                  Optional<Message> message,
                                                                  MPFS3Client mpfs3Client) {
        return Single.fromCallable(() -> String.valueOf(currentFieldValue)).flatMapMaybe(presSignedUrl ->
                (isUri ? Single.just(presSignedUrl) : getURIFromURL(presSignedUrl).toSingle()).flatMapMaybe(uri -> {
                    if ((isUri && isStaticMPFS3Location(uri)) || (!isUri && !isStaticMPFS3Location(uri))) {
                        String fileName = index > -1
                                ? fieldPathKey + "[" + index + "]"
                                : fieldPathKey;
                        String finalKey = generateDestinationS3KeyForPresignedUrl(fileName, messageKey, isResponse);
                        logger.debug(() -> "Replacing pre-signed URL for field: ["
                                + fieldNames.get(0) + "] with URI: " + finalKey);
                        payload.put(fieldNames.get(0), finalKey);

                        return Maybe.just(Arrays.asList(Pair.of(fileName, presSignedUrl)));
                    } else {
                        logger.debug(() -> "Pre-signed URL for field: [" + fieldNames.get(0)
                                + "] is already in MPF's s3. Replacing with URI: " + uri);
                        payload.put(fieldNames.get(0), uri);
                        if (message.isPresent()) {
                            return Maybe.fromCallable(() -> Timer.start())
                                    .flatMap(sample -> mpfs3Client.getObjectAttributes(uri)
                                            .flatMapMaybe(attrResp -> {
                                                message.get().increaseTotalMessageSize(
                                                        attrResp.objectSize());
                                                return Maybe.empty();
                                            }).doOnEvent((val, err) -> sample.stop(
                                                    getObjectAttributesTimer))
                                            .flatMap(ign -> Maybe.empty()));
                        }
                        return Maybe.empty();
                    }
                }));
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
     * @param isResponse        Indicate whether this is a response message or not
     * @param isUri             Indicate whether this message contains URIs (true) or URLs (false) to copy
     * @return List of pairs of File Name and its pre-signed URL
     */
    private Maybe<List<Pair<String, String>>> traverseArrayToReplaceWithUri(List<String> fieldNames,
                                                                            String fieldPathKey,
                                                                            ArrayList<Object> fieldArray,
                                                                            String messageKey,
                                                                            ContextLogger logger,
                                                                            boolean isResponse,
                                                                            boolean isUri,
                                                                            Optional<Message> message,
                                                                            MPFS3Client mpfs3Client) {
        AtomicInteger arrayIndex = new AtomicInteger(0);
        return Observable.fromIterable(fieldArray).flatMapMaybe(currentField -> {
            if (currentField instanceof Map) {
                List<String> tempFieldNames = new ArrayList<>(fieldNames);
                return getUrlValueAndReplaceWithUri(tempFieldNames, fieldPathKey, (Map<String, Object>) currentField,
                        messageKey, arrayIndex.getAndIncrement(), logger, isResponse, isUri, message, mpfs3Client);
            } else {
                return Maybe.empty();
            }
        }).toList().flatMapMaybe(nestedLists -> Maybe.just(nestedLists.stream()
                .flatMap(List::stream).collect(Collectors.toList())));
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
    private static Boolean isStaticMPFS3Location(String uri) {
        return MPFS3STATICPATHPATTERN.matcher(uri).find();
    }

    /**
     * Generate the S3 key of the destination file for copying the presigned url.
     *
     * @param presignedUrlFieldName Field name containing a presigned url. Fields separated by "|"
     * @param s3MessageKey          S3 key of message to associate presigned url with. Will prefix destination s3 file.
     * @param isResponse            True if key is being generated for pre-signed urls on a response message
     * @return S3 key of copy destination for the presignedUrl with the given field name.
     */
    public static String generateDestinationS3KeyForPresignedUrl(String presignedUrlFieldName,
                                                                 String s3MessageKey,
                                                                 boolean isResponse) {
        return String.format("%s-%s%s", s3MessageKey, isResponse ? "response-" : "", presignedUrlFieldName
                .replaceAll(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR), S3_CLASS_SEPARATOR));
    }

    /**
     * For a given list of MPF S3 locations, generate a presigned url for each, and return an updated payload string
     *
     * @param sourcePresignedUrlFieldNames Field names containing mpf s3 locations to generate presigned urls for
     * @param payload                      Message payload to update with pre-signed urls
     * @param payloadSchemaName            Payload schema name of payload to update
     * @param mpfS3Client                  MPF S3 client
     * @return Json encoded payload string updated with the generated presigned urls.
     */
    public Single<String> generatePresignedUrlsFromMPFS3Location(List<String> sourcePresignedUrlFieldNames,
                                                                 Map<String, Object> payload,
                                                                 String payloadSchemaName, MPFS3Client mpfS3Client) {
        return Observable.fromIterable(sourcePresignedUrlFieldNames)
                .flatMapCompletable(sourcePresignedUrlFieldName -> generatePresignedUrlFromMPFS3Location(
                        sourcePresignedUrlFieldName, payload, payloadSchemaName, mpfS3Client))
                .andThen(Single.defer(() -> Single.just(Json.encode(payload))));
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
     * @param messageProcessingId          Message processing id of message.
     * @param ownerId                      owner id partition where message is stored.
     * @param messageProcessingStartedTime Message processing started time of message.
     * @param dataspace                    dataspace partition where message is stored.
     * @return The s3 key of the message that can be used with the s3ClientRx or extended for use with MPFS3Client.
     */
    public static String generateS3KeyForV2Message(String messageProcessingId, String ownerId,
                                                   long messageProcessingStartedTime, String dataspace) {
        return MPFS3Client.generateKeyV2(messageProcessingId, ownerId,
                getDateFromEpochTime(messageProcessingStartedTime), dataspace, S3TypeEnum.STATIC);
    }

    /**
     * Generate the s3 key that a v2 message will reference and be stored at.
     *
     * @param messageProcessingId          Message processing id of message.
     * @param ownerId                      owner id partition where message is stored.
     * @param messageProcessingStartedTime Message processing started time of message.
     * @param dataspace                    dataspace partition where message is stored.
     * @param s3TypeEnum                   s3 bucket type where message is stored.
     * @return The s3 key of the message that can be used with the s3ClientRx or extended for use with MPFS3Client.
     */
    public static String generateS3KeyForV2Message(String messageProcessingId, String ownerId,
                                                   long messageProcessingStartedTime, String dataspace,
                                                   S3TypeEnum s3TypeEnum) {
        return MPFS3Client.generateKeyV2(messageProcessingId, ownerId,
                getDateFromEpochTime(messageProcessingStartedTime), dataspace, s3TypeEnum);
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
    public Single<S3ClientRx> getS3Client(MPFContextReqsCarrier contextReqs, Message message) {
        return getS3Client(contextReqs, message.getContext().getHeaders());
    }

    /**
     * Creates the s3 client. MPF V2 Impl.
     *
     * @param contextReqs Required objects to create a context
     * @param headers     RequestHeaderV2
     * @return single of s3 client
     */
    public Single<S3ClientRx> getS3Client(MPFContextReqsCarrier contextReqs, HeadersInternalRequestHeaderV2 headers) {
        DNPMessageHeaderInternal messageHeaderInternal = MessageUtils.createDNPMessageHeader(headers);
        return getS3Client(contextReqs, headers, messageHeaderInternal);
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
