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
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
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
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.utils.exceptions.DecodeException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import java.net.URI;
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
    private static Timer s3CopyPayloadTimer = null;
    private final Timer s3GeneratePresignedUrlTimer;
    protected static Timer multiRegionStaticCopyTimer = null;
    protected static Timer multiRegionTransferCopyTimer = null;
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
        multiRegionStaticCopyTimer = metricRegistry.timer(this.getClass(), "multiregion.s3.static.copy");
        multiRegionTransferCopyTimer = metricRegistry.timer(this.getClass(), "multiregion.s3.transfer.copy");
    }

    /**
     * Retrieves the MPF V1 Message from s3.
     *
     * @param s3ObjectId  s3 id of object to get
     * @param dnpHeaders  dnp headers object
     * @param mpfs3Client the mpf s3 client
     * @return json string of object retrieved from s3
     * @deprecated This is for V1 use only and will be removed when v1 code is
     */
    @Deprecated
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
     * @param messageStackEntry Message stack entry describing message to retrieve
     * @param mpfs3Client       the mpf s3 client
     * @param logger            ContextLogger
     * @return Single of get object response containing json string of object retrieved from s3
     */
    public Single<ResponseBytes<GetObjectResponse>> getMPFMessageFromS3(MessageStackEntry messageStackEntry,
                                                                        MPFS3Client mpfs3Client,
                                                                        ContextLogger logger) {
        return getMPFMessageFromS3(MessageKeyUtils.determineS3MessageKey(messageStackEntry), mpfs3Client, logger);
    }

    /**
     * Retrieves the latest version of an MPF V2 Message from s3.
     *
     * @param s3MessageKey  full s3 key of object to get
     * @param mpfs3Client   the mpf s3 client
     * @param logger        ContextLogger
     * @return Single of get object response containing json string of object retrieved from s3
     */
    public Single<ResponseBytes<GetObjectResponse>> getMPFMessageFromS3(String s3MessageKey, MPFS3Client mpfs3Client,
                                                                        ContextLogger logger) {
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
     * @param mpfs3Client   the mpf s3 client
     * @param messageLogger logger from the message being processed
     * @return json string of object retrieved from s3
     */
    public Single<String> getMPFMessageFromS3(String s3MessageKey,
                                              String s3VersionId,
                                              MPFS3Client mpfs3Client,
                                              ContextLogger messageLogger) {
        messageLogger.debug("getMPFMessageFromS3() key: {}", s3MessageKey);
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> mpfs3Client.readV2MessageFromS3(s3MessageKey, s3VersionId, messageLogger)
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
     * @param s3MessageKeyRelative wv client key relative for message object to get from s3\
     * @param s3Client                     the worldview s3 client
     * @param logger                       context logger
     * @return json string of object retrieved from s3
     */
    public Single<String> getMPFMessageFromS3(String s3MessageKeyRelative,
                                              S3ClientRx s3Client,
                                              ContextLogger logger) {
        logger.debug(() -> "getMPFMessageFromS3() key: " + s3MessageKeyRelative);
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> s3Client.getUnmodeledObjectAsBytes(S3TypeEnum.STATIC, s3MessageKeyRelative)
                        .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer))
                        .switchIfEmpty(Single.error(new RuntimeException("Failed to read file with key "
                                + s3MessageKeyRelative + " from s3.")))
                        .map(messageBytes -> new String(messageBytes, StandardCharsets.UTF_8))
                        .doOnSuccess(responseString -> logger.debug(() -> "Response string from s3: " + MessageUtils
                                .censorAuthZToken(responseString))));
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
        messageLogger.debug(() -> "getMPFMessageFromS3Transfer() key: " + s3MessageKey);
        return mpfs3Client.readV2MessageFromS3Transfer(s3MessageKey, messageLogger)
                .map(responseBytes -> {
                    String responseString = new String(responseBytes.asByteArray());
                    messageLogger.debug(() -> "Response string from s3: " + MessageUtils
                            .censorAuthZToken(responseString));
                    return responseString;
                });
    }

    /**
     * Get a key relative to use with the worldview client from a key relative used with the mpf s3 client.
     *
     * @param uri Uri to get a worldview client key relative for
     * @return Worldview s3 client key relative for the file at the MPF S3 URI.
     */
    private static String getS3ClientRxUriFromMPFS3Uri(String uri) {
        String mpfSystemPart = "/mpf-system/";
        return isMPFS3Location(uri) ? uri.substring(uri.indexOf(mpfSystemPart) + mpfSystemPart.length()) : uri;
    }

    /**
     * Retrieves the MPF V2 Message from s3.
     *
     * @param messageStackEntry            Stack entry corresponding to message to get from s3
     * @param getLatestVersion             False to get the version specified on stack entry. True to get the latest.
     * @param mpfS3Client                  the mpf s3 client
     * @param messageLogger                the logger from message being processed
     * @return decoded message object retrieved from s3 updated with the version that was retrieved
     */
    public Single<Message> getAndDecodeS3File(MessageStackEntry messageStackEntry,
                                              boolean getLatestVersion,
                                              MPFS3Client mpfS3Client, ContextLogger messageLogger) {
        Single<Message> decodedMessage;
        if (getLatestVersion) {
            decodedMessage = getMPFMessageFromS3(messageStackEntry, mpfS3Client, messageLogger)
                    .flatMap(responseBytes -> {
                        String responseString = new String(responseBytes.asByteArray());
                        String versionId = responseBytes.response().versionId();
                        messageLogger.debug(() -> "Response string from s3 for version [" + versionId + "]: "
                                + MessageUtils.censorAuthZToken(responseString));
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
            decodedMessage = getAndDecodeS3File(messageStackEntry, mpfS3Client, messageLogger)
                    .map(message -> message.withS3VersionId(messageStackEntry.getS3VersionId()));
        }
        return decodedMessage;
    }

    /**
     * Retrieves the MPF V2 Message from s3.
     *
     * @param messageStackEntry Message stack entry describing message to retrieve
     * @param mpfS3Client       the mpf s3 client
     * @param logger            the logger from message being processed
     * @return decoded message object retrieved from s3
     */
    public Single<Message> getAndDecodeS3File(MessageStackEntry messageStackEntry,
                                              MPFS3Client mpfS3Client,
                                              ContextLogger logger) {
        return getMPFMessageFromS3(MessageKeyUtils.determineS3MessageKey(messageStackEntry),
                messageStackEntry.getS3VersionId(), mpfS3Client, logger)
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
     * @param mpfS3Client   the mpf s3 client
     * @param messageLogger the logger from message being processed
     * @return json string of object retrieved from s3
     */
    public Single<Message> getAndDecodeS3File(String s3MessageKey, MPFS3Client mpfS3Client,
                                              ContextLogger messageLogger) {
        return getMPFMessageFromS3(s3MessageKey, mpfS3Client, messageLogger)
                .map(responseBytes -> {
                    String responseString = new String(responseBytes.asByteArray());
                    String versionId = responseBytes.response().versionId();
                    messageLogger.debug(() -> "Response string for version " + versionId + " from s3: " + MessageUtils
                            .censorAuthZToken(responseString));
                    return com.tracelink.dnp.utils.parser.Json.IMPL.decodeValueRelaxed(responseString, Message.class)
                            .map(message -> message.withS3VersionId(versionId))
                            .orElseThrow(ex -> new DecodeException("Failed to decode s3 file to Message class with"
                                    + " key: " + s3MessageKey, ex));
                });
    }

    /**
     * Retrieves the latest version of an MPF V2 Message from s3.  This is just a convenience method since the
     * passed full message key will have to be truncated to be read by the passed s3 client.
     *
     * @param s3MessageKey  full s3 key of message to get from s3
     * @param s3Client      the worldview s3 client
     * @param messageLogger the logger from message being processed
     * @return json string of object retrieved from s3
     */
    public Single<Message> getAndDecodeS3File(String s3MessageKey, S3ClientRx s3Client,
                                              ContextLogger messageLogger) {
        String s3MessageKeyRelative = getS3ClientRxUriFromMPFS3Uri(s3MessageKey);
        return getMPFMessageFromS3(s3MessageKeyRelative, s3Client, messageLogger)
                .map(responseString -> com.tracelink.dnp.utils.parser.Json.IMPL.decodeValueRelaxed(responseString,
                                Message.class)
                        .orElseThrow(ex -> new DecodeException("Failed to decode s3 file to Message class with"
                                + " key: " + s3MessageKey, ex)));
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
                                        + " key: " + s3MessageKey, ex)))
                .map(message -> message.withS3VersionId(s3VersionId));
    }

    /**
     * Retrieves the MPF V2 Message from s3 using worldview s3 client.
     *
     * @param messageStackEntry Message stack entry for message to retrieve from s3
     * @param s3Client          the worldview s3 client
     * @param logger            context logger
     * @return json string of object retrieved from s3
     */
    public Single<Message> getAndDecodeS3File(MessageStackEntry messageStackEntry, S3ClientRx s3Client,
                                              ContextLogger logger) {
        return getMPFMessageFromS3(MessageKeyUtils.determineS3MessageKey(messageStackEntry), s3Client, logger)
                .map(responseString ->
                        com.tracelink.dnp.utils.parser.Json.IMPL.decodeValueRelaxed(responseString, Message.class)
                                .orElseThrow(ex -> new DecodeException("Failed to decode s3 file to Message class with"
                                        + " key: " + MessageKeyUtils.determineS3MessageKey(messageStackEntry), ex)));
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
        contextLogger.debug(() -> "saveMPFMessageToS3() key: " + s3ObjectId);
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
     * Saves the given MPF V2 Message to s3 using worldview S3 client in static bucket
     * and updates the message with new version id.
     *
     * @param message       message to store in s3
     * @param messageExists True if message exists, null if unknown, false if does not already exist.
     * @param clientRx      Worldview S3 Client
     * @return full s3 key of the object that was stored
     */
    public Single<String> saveMPFMessageToS3(Message message,
                                             Boolean messageExists,
                                             S3ClientRx clientRx) {
        return saveMPFMessageToS3Bucket(message, messageExists, clientRx, S3TypeEnum.STATIC);
    }

    /**
     * Saves the given MPF V2 Message to s3 using worldview S3 client in transfer bucket
     * and updates the message with new version id.
     *
     * @param message       message to store in s3
     * @param messageExists True if message exists, null if unknown, false if does not already exist.
     * @param clientRx      Worldview S3 Client
     * @return full s3 key and version id of the object that was stored
     */
    public Single<String> saveMPFMessageToS3Transfer(Message message,
                                                     Boolean messageExists,
                                                     S3ClientRx clientRx) {
        return saveMPFMessageToS3Bucket(message, messageExists, clientRx, S3TypeEnum.TRANSFER);
    }

    /**
     * Saves the given MPF V2 Message to s3 using worldview S3 client in the specified bucket
     * and updates the message with new version id.
     *
     * @param message       message to store in s3
     * @param messageExists True if message exists, null if unknown, false if does not already exist.
     * @param clientRx      Worldview S3 Client
     * @param bucket        Bucket type to store message
     * @return full s3 key and version id of the object that was stored
     */
    private Single<String> saveMPFMessageToS3Bucket(Message message,
                                                    Boolean messageExists,
                                                    S3ClientRx clientRx,
                                                    S3TypeEnum bucket) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> {
                    String fullMessageKey = MessageKeyUtils.determineS3MessageKey(message);
                    if (bucket.equals(S3TypeEnum.TRANSFER)) {
                        fullMessageKey = MessageKeyUtils.createS3TransferMessageKeyForSelf(message);
                    }
                    String finalFullMessageKey = fullMessageKey;
                    return com.tracelink.dnp.utils.parser.Json.encode(message).toSingle()
                            .flatMap(messagePayloadJson ->
                                    (Objects.isNull(messageExists)
                                            ? clientRx.doesObjectExist(bucket, finalFullMessageKey)
                                            : Single.just(messageExists))
                                            .flatMap(isUpdate -> isUpdate
                                                    ? clientRx.updateUnmodeledObjectAsBytes(bucket, finalFullMessageKey,
                                                    messagePayloadJson.getBytes())
                                                    : clientRx.putUnmodeledObjectAsBytes(bucket, finalFullMessageKey,
                                                    messagePayloadJson.getBytes()))
                                            .doOnEvent((resp, ex) -> sample.stop(s3WriteMetricTimer))
                                            .map(resp -> {
                                                message.setS3VersionId(resp.versionId());
                                                return finalFullMessageKey;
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
        return saveMPFMessageToS3(message, MessageKeyUtils.createS3TransferMessageKeyForSelf(message), mpfs3Client,
                S3TypeEnum.TRANSFER);
    }

    /**
     * For a given list of presignedUrls, copy each to MPF S3 locations and return an updated payload string
     *
     * @param sourcePresignedUrlFieldpaths Field names containing pre-signed urls to copy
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
        return Observable.fromIterable(sourcePresignedUrlFieldpaths).flatMapCompletable(sourcePresignedUrlFieldName ->
             Completable.defer(() -> copyPresignedUrlToMPFS3Location(sourcePresignedUrlFieldName, payload,
                            payloadSchemaName, message, clientRx, logger)))
                .andThen(Single.defer(() -> Single.just(Json.encode(payload))));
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
        return Observable.fromIterable(sourcePresignedUrlFieldNames).flatMapCompletable(sourcePresignedUrlFieldName ->
                copyPresignedUrlToMPFS3LocationIfNeeded(sourcePresignedUrlFieldName, payload, payloadSchemaName,
                            message, mpfS3Client, logger));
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
     * @return Completable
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
                    return copyUrlFileAndReplaceWithUri(fields, sourcePresignedUrlFieldPath, payload, -1, message,
                            logger, new S3ClientHolder(clientRx))
                            .doOnEvent((disp) -> sample.stop(s3GeneratePresignedUrlTimer));
                }).doOnError(err -> logger.error(String.format(PRESIGNED_URL_COPY_FAILED, sourcePresignedUrlFieldPath,
                                payloadSchemaName), err));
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
     * @return Completable
     */
    private Completable copyPresignedUrlToMPFS3LocationIfNeeded(String sourcePresignedUrlFieldPath,
                                                                Map<String, Object> payload,
                                                                String payloadSchemaName, Message message,
                                                                MPFS3Client mpfS3Client,
                                                                ContextLogger logger) {
        return Single.fromCallable(() -> Arrays.stream(sourcePresignedUrlFieldPath
                        .split(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR))).collect(Collectors.toList()))
                .flatMapCompletable(fields -> copyUrlFileAndReplaceWithUri(fields, sourcePresignedUrlFieldPath, payload,
                        -1, message, logger, new S3ClientHolder(mpfS3Client)))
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
     * @param s3ClientHolder Holder for S3 client
     * @return Completable
     */
    private Completable copyUrlFileAndReplaceWithUri(List<String> fieldNames, String fieldPathKey,
                                                     Map<String, Object> payload, int index, Message message,
                                                     ContextLogger logger, S3ClientHolder s3ClientHolder) {
        return Single.fromCallable(fieldNames::isEmpty)
                .flatMapCompletable(isEmpty -> {
                    if (!isEmpty) {
                        Object currentFieldValue = payload.get(fieldNames.get(0));
                        if (currentFieldValue instanceof String) {
                            return updateToUriAndCopyFileIfNeeded(fieldNames, fieldPathKey, payload, index, logger,
                                    String.valueOf(currentFieldValue), message, s3ClientHolder);
                        } else {
                            return traverseToFindUrl(fieldNames, fieldPathKey, index, logger, currentFieldValue,
                                    message, s3ClientHolder);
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
     * @param s3ClientHolder    Holder for S3 client
     * @return Completable
     */
    private Completable traverseToFindUrl(List<String> fieldNames, String fieldPathKey, int index,
                                          ContextLogger logger, Object currentFieldValue, Message message,
                                          S3ClientHolder s3ClientHolder) {
        if (currentFieldValue != null && fieldNames.size() > 1) {
            // Further traversing needed
            String previousField = fieldNames.remove(0);
            if (currentFieldValue instanceof ArrayList) {
                return handleArrayField(fieldNames, fieldPathKey, index, logger,
                        (ArrayList<Object>) currentFieldValue, previousField, message, s3ClientHolder);
            } else {
                logger.debug(() -> "URL not found at level [" + previousField
                        + "] Traversing to next level [" + fieldNames.get(0) + "]");
                return copyUrlFileAndReplaceWithUri(fieldNames, fieldPathKey,
                        (Map<String, Object>) currentFieldValue, -1, message, logger, s3ClientHolder);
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
     * @param s3ClientHolder    Holder for S3 client
     * @return Completable
     */
    private Completable handleArrayField(List<String> fieldNames, String fieldPathKey, int index, ContextLogger logger,
                                         ArrayList<Object> currentFieldValue, String arrayFieldName, Message message,
                                         S3ClientHolder s3ClientHolder) {
        logger.debug(() -> "Found array at field: " + arrayFieldName);
        String updatedFieldPath = index > -1
                ? updateFieldPathForIndex(fieldNames, fieldPathKey, index)
                : fieldPathKey;
        return traverseArrayToReplaceWithUri(fieldNames, updatedFieldPath, currentFieldValue, logger, message,
                s3ClientHolder);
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
     * @param s3ClientHolder    Holder for S3 client
     * @return Completable
     */
    private Completable updateToUriAndCopyFileIfNeeded(List<String> fieldNames, String fieldPathKey,
                                                       Map<String, Object> payload, int index, ContextLogger logger,
                                                       String currentFieldValue, Message message,
                                                       S3ClientHolder s3ClientHolder) {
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
                                return s3ClientHolder.copyPreSignedUrlFile(fieldNames, fieldPathKey, payload, index,
                                        logger, message, currentFieldValue, isMultiRegion);
                            } else if (isMpfS3Location || isLegacyS3Location) {
                                // Replace MPF-static URLs with URIs, copy to transfer if multi-region,
                                // and update message size
                                return updateMPFLocationToUriAndCopyFileIfNeeded(fieldNames,
                                        getFileName(fieldPathKey, index), payload, logger, uri, message, isMultiRegion,
                                        s3ClientHolder);
                            } else {
                                // Fail if pre-signed url field value is not a URL and not an MPF S3 URI
                                return Completable.error(new MPFBadRequestException(String.format("Pre-signed url field"
                                                + " %s does not contain a valid url for message with id %s.",
                                        fieldPathKey, message.getMessageProcessingId())));
                            }
                        })
                        .onErrorResumeNext(err -> {
                            if (message.getMessageClass().equals(MPFMessageClass.ERROR_RESPONSE) || (isMultiRegion
                                    && DeciderMessageUtils.isResponseOrErrorMessageClass(message.getMessageClass()))) {
                                String errorMessage = String.format(PRESIGNED_URL_COPY_WARN, fieldPathKey);
                                logger.warn(errorMessage, err);
                                return Completable.complete();
                            } else {
                                return Completable.error(err);
                            }
                        }));
    }

    /**
     * For MPF S3 locations, update the field with the URI and copy static files to transfer for multi-region messages
     *
     * @param fieldNames             List of field names representing the path to the field within the payload structure
     * @param fileName               Target file name for copied files
     * @param payload                Payload to update field on
     * @param logger                 Context logger
     * @param uri                    URI for MPF S3 location to set on payload
     * @param message                Message with payload to update
     * @param isCopyNeededToTransfer True, if need to copy to transfer. False, if only need to update payload.
     * @param s3ClientHolder         Holder for S3 client
     * @return Completable
     */
    private Completable updateMPFLocationToUriAndCopyFileIfNeeded(List<String> fieldNames, String fileName,
                                                                  Map<String, Object> payload, ContextLogger logger,
                                                                  String uri, Message message,
                                                                  boolean isCopyNeededToTransfer,
                                                                  S3ClientHolder s3ClientHolder) {
        return Single.fromCallable(() -> isCopyNeededToTransfer)
                .flatMapCompletable(isCopyNeeded -> {
                    if (isCopyNeeded) {
                        return s3ClientHolder.doesObjectExistInTransfer(uri, logger)
                                .flatMapCompletable(isInTransfer -> {
                                    if (isInTransfer) {
                                        return Completable.complete();
                                    } else {
                                        return copyToTransferBucket(fieldNames, fileName, payload, logger, uri, message,
                                                s3ClientHolder);
                                    }
                                });
                    } else {
                        return Completable.fromAction(() -> replaceUrlWithUri(fieldNames, payload, logger, uri));
                    }
                });
    }

    /**
     * Copy file that already exists in the static bucket into the transfer bucket for multi-region.
     *
     * @param fieldNames             List of field names representing the path to the field within the payload structure
     * @param fileName               Target file name for copied files
     * @param payload                Payload to update field on
     * @param logger                 Context logger
     * @param uri                    URI for MPF S3 location to set on payload
     * @param message                Message with payload to update
     * @param s3ClientHolder         Holder for S3 client
     * @return Completable
     */
    private static Completable copyToTransferBucket(List<String> fieldNames, String fileName,
                                                    Map<String, Object> payload, ContextLogger logger, String uri,
                                                    Message message, S3ClientHolder s3ClientHolder) {
        logger.debug(() -> "Pre-signed URL for field: [" + fieldNames.get(0)
                + "] is already in MPF's STATIC s3, but the message is multi region, so the"
                + " file will be copied into the TRANSFER bucket");
        String finalKey = generateDestinationS3KeyForPresignedUrl(fileName,
                s3ClientHolder.getMessageKeyRelative(message, S3TypeEnum.TRANSFER), message);
        Timer.Sample sample = Timer.start();
        return s3ClientHolder.copyFileFromStaticUriToTransfer(uri, finalKey, logger)
                .doOnEvent(err -> sample.stop(multiRegionTransferCopyTimer))
                .doOnComplete(() -> payload.put(fieldNames.get(0), finalKey));
    }

    /**
     * Replace the URL with a URI for a file already in MPF's S3.
     *
     * @param fieldNames List of String fields representing hierarchy in the payload
     * @param payload    Payload to replace URL on
     * @param logger     Context Logger
     * @param uri        URI to replace URL with
     */
    private void replaceUrlWithUri(List<String> fieldNames, Map<String, Object> payload, ContextLogger logger,
                                   String uri) {
        logger.debug(() -> "Pre-signed URL for field: [" + fieldNames.get(0)
                + "] is already in MPF's s3. Replacing with URI: " + uri);
        payload.put(fieldNames.get(0), uri);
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
     *
     * @param fieldNames     List of field names representing the path to the field within the payload structure
     * @param fieldPathKey   String representation of the fields path to the fields in the payload structure
     * @param fieldArray     Payload field that is an array
     * @param logger         ContextLogger
     * @param message        Message
     * @param s3ClientHolder Holder for S3 client
     * @return Completable
     */
    private Completable traverseArrayToReplaceWithUri(List<String> fieldNames, String fieldPathKey,
                                                      ArrayList<Object> fieldArray, ContextLogger logger,
                                                      Message message, S3ClientHolder s3ClientHolder) {
        AtomicInteger arrayIndex = new AtomicInteger(0);
        return Observable.fromIterable(fieldArray).flatMapCompletable(currentField -> {
            if (currentField instanceof Map) {
                List<String> tempFieldNames = new ArrayList<>(fieldNames);
                return copyUrlFileAndReplaceWithUri(tempFieldNames, fieldPathKey, (Map<String, Object>) currentField,
                        arrayIndex.getAndIncrement(), message, logger, s3ClientHolder);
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
     * @param isMultiRegion     Indicates if the message is multi region
     * @return Completable
     */
    private Completable generatePreSignedUrlAndReplaceUri(List<String> fieldNames, Map<String, Object> payload,
                                                          MPFS3Client mpfs3Client, String payloadSchemaName,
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
                                        payloadSchemaName, currentUri, mpfs3Client, isMultiRegion);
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
                                            mpfs3Client, payloadSchemaName, isMultiRegion);
                                } else {
                                    return generatePreSignedUrlAndReplaceUri(fieldNames,
                                            (Map<String, Object>) currentField, mpfs3Client, payloadSchemaName,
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
     * @param mpfS3Client          MPF S3 client
     * @param isMultiRegion        Indicates whether the message is multi-region and hence files must be copied to the
     *                             transfer bucket
     * @return Completable
     */
    private Completable generatePreSignedUrlAndUpdatePayloadField(List<String> fieldNames, Map<String, Object> payload,
                                                                  String payloadSchemaName, String currentUrlFieldValue,
                                                                  MPFS3Client mpfS3Client, boolean isMultiRegion) {
        return (isMultiRegion
                ? generatePresignedUrlTransfer(payloadSchemaName, currentUrlFieldValue, mpfS3Client)
                : generatePresignedUrl(payloadSchemaName, currentUrlFieldValue, mpfS3Client))
                .flatMapCompletable(presignedUrl -> {
                    payload.put(fieldNames.get(0), presignedUrl);
                    return Completable.complete();
                });
    }

    /**
     * Generate pre-signed URL for the transfer bucket
     *
     * @param payloadSchemaName         Schema name of payload object
     * @param currentUrlFieldValue      Current pre-signed url field value being processed
     * @param mpfS3Client               MPF S3 client
     * @return Single of pre-signed URL string
     */
    private Single<String> generatePresignedUrlTransfer(String payloadSchemaName, String currentUrlFieldValue,
                                                        MPFS3Client mpfS3Client) {
        contextLogger.debug(() -> "Generating pre-signed URL for field: ["
                + currentUrlFieldValue + "] and payload: " + payloadSchemaName + " in MPF Transfer");
        return mpfS3Client.generatePresignedUrlTransfer(currentUrlFieldValue, contextLogger);
    }

    /**
     * Generate pre-signed URL for the static bucket
     *
     * @param payloadSchemaName         Schema name of payload object
     * @param currentUrlFieldValue      Current pre-signed url field value being processed
     * @param mpfS3Client               MPF S3 client
     * @return Single of pre-signed URL string
     */
    private Single<String> generatePresignedUrl(String payloadSchemaName, String currentUrlFieldValue,
                                             MPFS3Client mpfS3Client) {
        contextLogger.debug(() -> "Generating pre-signed URL for field: ["
                + currentUrlFieldValue + "] and payload: " + payloadSchemaName + " in MPF Static");
        return mpfS3Client.generatePresignedUrl(currentUrlFieldValue, contextLogger);
    }

    /**
     * Traverse an array field on the payload to generate pre-signed URLs and replace the URI values.
     *
     * @param fieldNames        List of field names representing the path to the field within the payload structure
     * @param fieldArray        Field on payload that is an array
     * @param mpfs3Client       MPF S3 Client
     * @param payloadSchemaName Payload schema name
     * @param isMultiRegion     Indicates if the message is multi-region
     * @return Completable
     */
    private Completable traverseArrayToReplaceWithUrl(List<String> fieldNames, ArrayList<Object> fieldArray,
                                                      MPFS3Client mpfs3Client, String payloadSchemaName,
                                                      boolean isMultiRegion) {
        return Observable.fromIterable(fieldArray).flatMapCompletable(currentField -> {
            if (currentField instanceof Map) {
                List<String> tempFieldNames = new ArrayList<>(fieldNames);
                return generatePreSignedUrlAndReplaceUri(tempFieldNames, (Map<String, Object>) currentField,
                        mpfs3Client, payloadSchemaName, isMultiRegion);
            } else {
                return Completable.complete();
            }
        });
    }

    /**
     * Determine if given path is a url.
     *
     * @param path Path to check if it is a url.
     * @return True if given string is a url, false otherwise.
     */
    private static boolean isUrl(String path) {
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
    private static Boolean isMPFS3Location(String uri) {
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
    public static Boolean isLegacyStaticMpfS3Location(String uri) {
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
        boolean isResponse = DeciderMessageUtils.isResponseOrErrorMessageClass(message.getMessageClass());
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
     * @param isMultiRegion                Indicate if the message is multi-region
     * @return Json encoded payload string updated with the generated presigned urls.
     */
    public Single<String> generatePresignedUrlsFromMPFS3Location(List<String> sourcePresignedUrlFieldNames,
                                                                 Map<String, Object> payload,
                                                                 String payloadSchemaName, MPFS3Client mpfS3Client,
                                                                 boolean isMultiRegion) {
        return Observable.fromIterable(sourcePresignedUrlFieldNames)
                .flatMapCompletable(sourcePresignedUrlFieldName -> generatePresignedUrlFromMPFS3Location(
                        sourcePresignedUrlFieldName, payload, payloadSchemaName, mpfS3Client, isMultiRegion))
                .andThen(Single.defer(() -> Single.just(Json.encode(payload))));
    }

    /**
     * Generate a presignedUrl for a MPF S3 location and update the payload's presigned url field with the new url
     *
     * @param sourcePresignedUrlFieldPath Field name containing presigned url to copy
     * @param payload                     Message payload to update with destination MPF S3 location
     * @param payloadSchemaName           Payload schema name of payload to update
     * @param mpfS3Client                 MPF S3 client
     * @param isMultiRegion               Indicate if the message is multi-region
     * @return Completable
     */
    private Completable generatePresignedUrlFromMPFS3Location(String sourcePresignedUrlFieldPath,
                                                              Map<String, Object> payload, String payloadSchemaName,
                                                              MPFS3Client mpfS3Client, boolean isMultiRegion) {
        return Single.fromCallable(Timer::start)
                .flatMapCompletable(sample ->
                        generatePreSignedUrlAndReplaceUri(Arrays.stream(sourcePresignedUrlFieldPath
                                                .split(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR)))
                                        .collect(Collectors.toList()),
                                payload, mpfS3Client, payloadSchemaName, isMultiRegion)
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

    /**
     * Object to hold optional s3 clients.
     * // TODO TL-5705 Remove once WV s3 client is no longer used for copying mpf pre-signed urls
     */
    private static class S3ClientHolder {
        private final Optional<S3ClientRx> wvS3Client;
        private final Optional<MPFS3Client> mpfS3Client;

        /**
         * Instantiate holder with worldview s3 client.
         *
         * @param clientRx Worldview s3 client
         */
        S3ClientHolder(S3ClientRx clientRx) {
            this.wvS3Client = Optional.ofNullable(clientRx);
            mpfS3Client = Optional.empty();
        }

        /**
         * Instantiate holder with mpf s3 client.
         *
         * @param mpfS3Client MPF S3 client instance
         */
        S3ClientHolder(MPFS3Client mpfS3Client) {
            this.wvS3Client = Optional.empty();
            this.mpfS3Client = Optional.ofNullable(mpfS3Client);
        }

        private Single<Boolean> doesObjectExistInTransfer(String key, ContextLogger logger) {
            if (mpfS3Client.isPresent()) {
                return mpfS3Client.get().doesObjectExistInTransfer(key, logger);
            } else {
                return wvS3Client.get().doesObjectExist(S3TypeEnum.TRANSFER, key);
            }
        }

        /**
         * Copy pre-signed URL file referenced on payload to MPF's static s3 location, and if the message is
         * multi-region, also copy to MPF's transfer s3 location. Updates the payload with the new location.
         *
         * @param fieldNames    List of field hierarchy to pre-signed URL field
         * @param fieldPathKey  String field path key to pre-signed URL field
         * @param payload       Payload to extract URL from and replace with URI
         * @param index         Index in array if field is contained in an array, else -1
         * @param logger        Context Logger
         * @param message       Message to copy pre-signed URL files for
         * @param preSignedUrl  Pre-signed URL extracted from field
         * @param isMultiRegion true is copying for a multi-region message
         * @return Completable
         */
        private Completable copyPreSignedUrlFile(List<String> fieldNames, String fieldPathKey,
                                                 Map<String, Object> payload, int index, ContextLogger logger,
                                                 Message message, String preSignedUrl, boolean isMultiRegion) {
            String fileName = getFileName(fieldPathKey, index);
            String localKeyForCopy = generateDestinationS3KeyForPresignedUrl(fileName,
                    getMessageKeyRelative(message, S3TypeEnum.STATIC), message);
            String finalKeyForCopy = generateDestinationS3KeyForPresignedUrl(fileName,
                    getMessageKeyRelative(message, S3TypeEnum.TRANSFER), message);
            String finalKeyForPayload = isMultiRegion ? finalKeyForCopy : localKeyForCopy;
            logger.debug(() -> "Replacing pre-signed URL for field: ["
                    + fieldNames.get(0) + "] with URI: " + finalKeyForPayload);
            boolean isTransferUrl = !isMultiRegion && MultiRegionMessageUtils.isOutgoingMessageMultiRegion(message);
            Timer.Sample sample = Timer.start();
            return copyFileFromPreSignedUrl(preSignedUrl, localKeyForCopy,
                    message.getContext().getPublishingOwnerId(), logger)
                    .doOnComplete(() -> {
                        sample.stop(isTransferUrl ? multiRegionStaticCopyTimer : s3CopyPayloadTimer);
                        logCopySuccess(fieldPathKey, message.getMessageProcessingId(), false, localKeyForCopy, logger);
                        payload.put(fieldNames.get(0), finalKeyForPayload);
                    })
                    .andThen(Completable.defer(() -> {
                        if (isMultiRegion) {
                            Timer.Sample transferSample = Timer.start();
                            return copyFileFromStaticUriToTransfer(localKeyForCopy, finalKeyForCopy, logger)
                                    .doOnEvent(err -> transferSample.stop(multiRegionTransferCopyTimer))
                                    .doOnComplete(() -> logCopySuccess(fieldPathKey, message.getMessageProcessingId(),
                                            true, finalKeyForPayload, logger));
                        } else {
                            return Completable.complete();
                        }
                    }));
        }

        /**
         * Copy a pre-signed url file to the given destination key relative in the static bucket.
         *
         * @param preSignedUrl           pre-signed url to copy
         * @param destinationKeyRelative destination key relative where the file will be copied.
         * @param ownerId                owner id to associate with copied file
         * @param logger                 logger
         * @return Completable once file has been copied.
         */
        private Completable copyFileFromPreSignedUrl(String preSignedUrl, String destinationKeyRelative,
                                                     String ownerId, ContextLogger logger) {
            Completable successCompletable = Completable.complete();
            if (wvS3Client.isPresent()) {
                successCompletable = wvS3Client.get().copyPresignedURLObject(preSignedUrl, S3TypeEnum.STATIC,
                        destinationKeyRelative).ignoreElement();
            } else if (mpfS3Client.isPresent()) {
                successCompletable = mpfS3Client.get().copyPresignedUrl(preSignedUrl, destinationKeyRelative, ownerId,
                                logger)
                        .ignoreElement();
            }
            return successCompletable;
        }

        /**
         * Copy a pre-signed url file to the given destination key relative in the static bucket.
         *
         * @param uri                    uri of file to copy
         * @param destinationKeyRelative destination key relative where the file will be copied.
         * @param logger                 logger
         * @return Completable once file has been copied.
         */
        private Completable copyFileFromStaticUriToTransfer(String uri, String destinationKeyRelative,
                                                            ContextLogger logger) {
            Completable successCompletable = Completable.complete();
            if (wvS3Client.isPresent()) {
                successCompletable = wvS3Client.get().copyObject(S3TypeEnum.STATIC, uri, S3TypeEnum.TRANSFER,
                                destinationKeyRelative)
                        .ignoreElement();
            } else if (mpfS3Client.isPresent()) {
                successCompletable = mpfS3Client.get().copyObjectFromUri(S3TypeEnum.STATIC, uri,
                        S3TypeEnum.TRANSFER, destinationKeyRelative, logger).ignoreElement();
            }
            return successCompletable;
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
            logger.debug(() -> String.format("Using %s S3 client, successfully copied file at path %s for message with"
                            + " messageProcessingId %s and URI: %s to the %s bucket",
                    wvS3Client.isPresent() ? "worldview" : "mpf", fieldPath, messageProcessingId, uri,
                    isMultiRegion ? "TRANSFER" : "STATIC"));
        }

        /**
         * Get the key relative for the given message for the client currently being held.
         *
         * @param message    Message to get key relative for
         * @return Key relative for the given message file in the given s3 bucket type.
         */
        private static String getMessageStaticKeyRelative(Message message) {
            return getMessageKeyRelative(message, S3TypeEnum.STATIC);
        }

        /**
         * Get the key relative for the given message for the client currently being held.
         *
         * @param message    Message to get key relative for
         * @return Key relative for the given message file in the given s3 bucket type.
         */
        private String getMessageTransferKeyRelative(Message message) {
            return getMessageKeyRelative(message, S3TypeEnum.TRANSFER);
        }

        /**
         * Get the key relative for the given message for the client currently being held.
         *
         * @param message    Message to get key relative for
         * @param s3TypeEnum S3 bucket type for key relative
         * @return Key relative for the given message file in the given s3 bucket type.
         */
        private static String getMessageKeyRelative(Message message, S3TypeEnum s3TypeEnum) {
            boolean isLegacyKey = isLegacyMpfS3Location(MessageKeyUtils.determineS3MessageKey(message));
            String messageKey;
            if (isLegacyKey || !MPFConfigRetriever.getInstance().useNewS3Prefix()) {
                String date = getDateFromEpochTime(message.getMessageProcessingStartedTime());
                messageKey = s3TypeEnum == S3TypeEnum.STATIC
                        ? MPFS3Client.generateStaticLegacyKeyV2(message.getMessageProcessingId(),
                        message.getContext().getPublishingOwnerId(), date,
                        message.getContext().getHeaders().getDataspace())
                        : MPFS3Client.generateTransferLegacyKeyV2(message.getMessageProcessingId(),
                        message.getContext().getPublishingOwnerId(), date,
                        message.getContext().getHeaders().getDataspace());
            } else {
                messageKey = s3TypeEnum.equals(S3TypeEnum.TRANSFER)
                        ? MessageKeyUtils.createS3TransferMessageKeyForSelf(message)
                        : MessageKeyUtils.determineS3MessageKey(message);
            }
            return messageKey;
        }
    }
}
