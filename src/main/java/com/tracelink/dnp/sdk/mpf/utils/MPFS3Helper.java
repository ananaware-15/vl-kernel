/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;

import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.util.Date;
import java.util.TimeZone;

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
     * @param s3ObjectId                    s3 id of object to get
     * @param dnpHeaders                    dnp headers object
     * @param messageProcessingStartedTime  UTC time that message processing was started
     * @param mpfs3Client                   the mpf s3 client
     * @return json string of object retrieved from s3
     */
    public Single<String> getMPFMessageFromS3(String s3ObjectId,
                                              DNPMessageHeaderInternal dnpHeaders,
                                              long messageProcessingStartedTime,
                                              MPFS3Client mpfs3Client) {
        Timer.Sample sample = Timer.start();
        String publishedDate = getDateFromEpochTime(messageProcessingStartedTime);
        return mpfs3Client.readFromS3(s3ObjectId, dnpHeaders.getContextualOwner(), publishedDate,
                        dnpHeaders.getDataSpace())
                .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer))
                .map(responseBytes -> {
                    String responseString = new String(responseBytes.asByteArray());
                    contextLogger.debug(() -> "Response string from s3: " + MessageUtils
                            .censorAuthZToken(responseString));
                    return responseString;
                });
    }

    /**
     * Retrieves and decodes the MPF V2 Message from s3.
     *
     * @param s3ObjectId                    s3 id of object to get
     * @param dnpHeaders                    dnp headers object
     * @param messageProcessingStartedTime  UTC time that message processing was started
     * @param mpfs3Client                   the mpf s3 client
     * @return json string of object retrieved from s3
     */
    public Single<Message> getAndDecodeMPFMessageFromS3(String s3ObjectId,
                                                       DNPMessageHeaderInternal dnpHeaders,
                                                       long messageProcessingStartedTime,
                                                       MPFS3Client mpfs3Client) {
        Timer.Sample sample = Timer.start();
        String publishedDate = getDateFromEpochTime(messageProcessingStartedTime);
        return mpfs3Client.readFromS3(s3ObjectId, dnpHeaders.getContextualOwner(), publishedDate,
                        dnpHeaders.getDataSpace())
                .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer))
                .map(responseBytes -> {
                    String responseString = new String(responseBytes.asByteArray());
                    contextLogger.debug(() -> "Response string from s3: " + MessageUtils
                            .censorAuthZToken(responseString));
                    return responseString;
                })
                .map(responseString -> Json.decodeValue(responseString, Message.class));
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
     * Saves the given MPF V2 Message to s3.
     *
     * @param messagePayloadJson            message payload json to store in s3
     * @param messageHeaderInternal         dnp header object
     * @param messageProcessingId           message processing ID
     * @param messageProcessingStartedTime  UTC time that message processing was started
     * @param mpfs3Client                   the mpf s3 client
     * @return s3 id of the object that was stored
     */
    public Single<String> saveMPFMessageToS3(String messagePayloadJson,
                                             DNPMessageHeaderInternal messageHeaderInternal,
                                             String messageProcessingId,
                                             long messageProcessingStartedTime,
                                             MPFS3Client mpfs3Client) {
        Timer.Sample sample = Timer.start();
        String publishedDate = getDateFromEpochTime(messageProcessingStartedTime);
        return mpfs3Client.putObjectAsBytes(messageProcessingId, messageHeaderInternal.getContextualOwner(),
                        publishedDate, messagePayloadJson.getBytes(), messageHeaderInternal.getDataSpace())
                .doOnEvent((resp, ex) -> sample.stop(s3WriteMetricTimer))
                .map(ign -> messageProcessingId);
    }

    private String getDateFromEpochTime(long epochTime) {
        Date publishedDate = Date.from(Instant.ofEpochMilli(epochTime));
        DateFormat dateFormat = new SimpleDateFormat("yyyyMMdd");
        dateFormat.setTimeZone(TimeZone.getTimeZone(UTC_TIMEZONE_ID));
        return dateFormat.format(publishedDate);
    }

}
