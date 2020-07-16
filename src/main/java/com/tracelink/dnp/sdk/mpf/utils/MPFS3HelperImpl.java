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
import com.tracelink.dnp.sdk.context.worldview.rx.AwsHubRx;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

/**
 * Mpf s3 helper class handles retrieving and storing mpf messages to and from s3.
 *
 * Created 10JUN2020
 * @author jlaske
 */
public class MPFS3HelperImpl implements MPFS3Helper {
    public static final String S3_RETURNED_EMPTY_RESPONSE =
            "s3 putStringWithoutCheckingForExistingObject call returned an empty response.";
    private final ContextLogger contextLogger;
    private final ModuleContext moduleContext;

    /**
     * Parameterized Constructor.
     *
     * @param contextLogger the context logger.
     * @param moduleContext the moduleContext.
     */
    public MPFS3HelperImpl(ContextLogger contextLogger, ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        this.contextLogger = contextLogger;
    }

    /**
     * Retrieves the MPF Message from s3.
     *
     * @param mpfKafkaMessageInternal kafka message containing s3 metadata and header info.
     * @return  a Single message internal from s3.
     */
    public Single<MessageInternal> getMPFMessageFromS3(MPFKafkaMessageInternal mpfKafkaMessageInternal) {
        S3ClientRx s3Client = AwsHubRx.getInstance(contextLogger, moduleContext)
                .getS3ClientRx(mpfKafkaMessageInternal.getDnpMessageHeaderInternal());
        Maybe<String> response =
                // TODO - https://tracelink.jira.com/browse/TLNK-18548 -
                //  This is a temporary workaround for the MPF team, we will remove these methods once
                //  data services addresses the blocking issue, change back to getString
                s3Client.getStringWithoutCheckingForExistingObject(
                        S3TypeEnum.DYNAMIC, mpfKafkaMessageInternal.getS3ObjectId());

        return response.flatMapSingle(responseString -> {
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
        S3ClientRx s3Client = AwsHubRx.getInstance(contextLogger, moduleContext)
                .getS3ClientRx(messageInternal.getDnpMessageHeaderInternal());
        String messageProcessingId = messageInternal.getMpfContextInternal().getMessageProcessingId();
        String s3ObjectId = generateS3ObjectId(messageProcessingId);
        Maybe<PutObjectResponse> response =
                // TODO - https://tracelink.jira.com/browse/TLNK-18548 -
                //  This is a temporary workaround for the MPF team, we will remove these methods once
                //  data services addresses the blocking issue, change back to putString
                s3Client.putStringWithoutCheckingForExistingObject(S3TypeEnum.DYNAMIC, s3ObjectId,
                        Json.encode(messageInternal));

        return response.switchIfEmpty(Single.error(new NotFoundException(S3_RETURNED_EMPTY_RESPONSE)))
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
     * Generates a unique relative key for s3 using a combination of message processing id
     * from the context header and the current time in milliseconds.
     * relative key should be in the form of message-processing-id-current-time-in-millis/
     * ie. 123456789-1591899156854/
     * full s3 key should be in the form of bucket-type/dataspace/app-name/relative-key
     * ie. dynamic/default/application-manager/123456789-1591899156854/
     *
     * @param messageProcessingId the message processing id of this message.
     * @return the generated s3 object id.
     */
    private static String generateS3ObjectId(String messageProcessingId) {
        return String.format("%s-%s", messageProcessingId, String.valueOf(System.currentTimeMillis()));
    }
}
