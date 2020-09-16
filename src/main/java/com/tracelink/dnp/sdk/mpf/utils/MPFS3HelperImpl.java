/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.worldview.factory.S3ClientRxFactory;
import com.tracelink.dnp.sdk.mpf.message.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.MPF_SYSTEM_NAME;

/**
 * Mpf s3 helper class handles retrieving and storing mpf messages to and from s3.
 *
 * Created 10JUN2020
 * @author jlaske
 */
public class MPFS3HelperImpl implements MPFS3Helper {
    public static final String S3_RETURNED_EMPTY_RESPONSE =
            "MPFS3Helper returned an empty response.";
    private final ContextLogger contextLogger;
    private final ModuleContext moduleContext;
    private final Vertx vertx;

    /**
     * Parameterized Constructor.
     *
     * @param contextLogger the context logger.
     * @param moduleContext the moduleContext.
     * @param vertx the vertx instance
     */
    public MPFS3HelperImpl(ContextLogger contextLogger, ModuleContext moduleContext, Vertx vertx) {
        this.moduleContext = moduleContext;
        this.contextLogger = contextLogger;
        this.vertx = vertx;
    }

    /**
     * Retrieves the MPF Message from s3.
     *
     * @param mpfKafkaMessageInternal kafka message containing s3 metadata and header info.
     * @return  a Single message internal from s3.
     */
    public Single<MessageInternal> getMPFMessageFromS3(MPFKafkaMessageInternal mpfKafkaMessageInternal) {
        var headers = MessageUtils
                .getHeadersFromMessage(mpfKafkaMessageInternal.getDnpMessageHeaderInternal(), moduleContext);
        headers.getContext().setAppName(MPF_SYSTEM_NAME);
        S3ClientRx s3Client = new S3ClientRxFactory(
                contextLogger,
                new HeadersImpl(headers,null).event(),
                moduleContext,
                vertx,
                null)
                .createClient();

        String s3ObjectId = mpfKafkaMessageInternal.getS3ObjectId();

        return s3Client.getString(S3TypeEnum.DYNAMIC, s3ObjectId)
                .switchIfEmpty(Single.error(new NotFoundException(S3_RETURNED_EMPTY_RESPONSE
                        + String.format(" for s3 object id: %s", s3ObjectId))))
                .flatMap(responseString -> {
                    // TODO change to debug after testing.
                    contextLogger.info("Response string from s3: " + responseString);
                    MessageInternal messageInternal = Json.decodeValue(responseString, MessageInternal.class);
                    return Single.just(messageInternal);
                });
    }

    /**
     * Saves the given MPF Message to s3.
     *
     * @param messageInternal the internal s3 message to store.
     * @return a Single containing the put object response as a string
     */
    public Single<MPFKafkaMessageInternal> saveMPFMessageToS3(MessageInternal messageInternal) {
        var headers = MessageUtils
                .getHeadersFromMessage(messageInternal.getDnpMessageHeaderInternal(), moduleContext);
        headers.getContext().setAppName(MPF_SYSTEM_NAME);
        S3ClientRx s3Client = new S3ClientRxFactory(contextLogger,
                new HeadersImpl(headers,null).event(), moduleContext, vertx, null)
                .createClient();
        String s3ObjectId = generateS3ObjectId(messageInternal.getMpfContextInternal());
        return s3Client.putString(S3TypeEnum.DYNAMIC, s3ObjectId, Json.encode(messageInternal))
                .flatMap(putObjectResponse -> {
                    MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
                    kafkaMessageInternal.setS3ObjectId(s3ObjectId);
                    // TODO will use s3 object version parameter once multi version support is introduced.
                    // kafkaMessageInternal.setS3ObjectVersion();
                    kafkaMessageInternal.setMpfHeaderInternal(messageInternal.getMpfHeaderInternal());
                    kafkaMessageInternal.setDnpMessageHeaderInternal(messageInternal.getDnpMessageHeaderInternal());
                    return Single.just(kafkaMessageInternal);
                });
    }

    /**
     * Generates a unique relative key for s3 using a combination of message processing id and the version
     * @param mpfContextInternal    - mpfContextInternal
     * @return  the generated s3 object id.
     */
    private static String generateS3ObjectId(MPFContextInternal mpfContextInternal) {
        return String.format("%s-%s", mpfContextInternal.getMessageProcessingId(), mpfContextInternal.getVersion());
    }
}
