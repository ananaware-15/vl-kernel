/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.logging.DnpLoggerImpl;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.checkerframework.checker.units.qual.C;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

/**
 * Mpf s3 helper class handles retrieving and storing mpf messages to and from s3.
 *
 * Created 10JUN2020
 * @author jlaske
 */
public class MPFS3HelperImpl implements MPFS3Helper {
    private final ContextLogger contextLogger;
    private final AwsClientConfiguration clientConfig;
    private final Map<Region, S3ClientRx> s3RxClientsByRegion = Maps.newHashMap();

    /**
     * Parameterized Constructor.
     *
     * @param contextLogger the context logger.
     * @param moduleContext the moduleContext.
     */
    public MPFS3HelperImpl(ContextLogger contextLogger, ModuleContext moduleContext) {
        this.clientConfig = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        this.contextLogger = contextLogger;
    }

    /**
     * Retrieves the MPF Message from s3.
     *
     * @param mpfKafkaMessageInternal kafka message containing s3 metadata and header info.
     * @return  a Single message internal from s3.
     */
    public Single<MessageInternal> getMPFMessageFromS3(MPFKafkaMessageInternal mpfKafkaMessageInternal) {
        S3ClientRx s3Client = getS3ClientRx(mpfKafkaMessageInternal.getDnpMessageHeaderInternal());
        Maybe<ResponseBytes<GetObjectResponse>> response =
                s3Client.getObject(S3TypeEnum.DYNAMIC, mpfKafkaMessageInternal.getS3ObjectId());

        return response.flatMapSingle(bytes -> {
            String message = bytes.asString(StandardCharsets.UTF_8);
            MessageInternal messageInternal = Json.decodeValue(message, MessageInternal.class);
            displayTextInputStream(bytes.asInputStream());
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
        S3ClientRx s3Client = getS3ClientRx(messageInternal.getDnpMessageHeaderInternal());
        String messageProcessingId = messageInternal.getMpfContextInternal().getMessageProcessingId();
        String s3ObjectId = generateS3ObjectId(messageProcessingId);
        Maybe<PutObjectResponse> response;

        try(InputStream inputStream = new ByteArrayInputStream(
                Json.encode(messageInternal).getBytes((StandardCharsets.UTF_8)));
            BufferedInputStream bufferedInputStream = new BufferedInputStream(inputStream)) {
            response = s3Client.putObject(S3TypeEnum.DYNAMIC, s3ObjectId, bufferedInputStream);
        } catch (IOException io) {
            return Single.error(io);
        }
        return response != null ? response.flatMapSingle(putObjectResponse -> {
            MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
            kafkaMessageInternal.setS3ObjectId(s3ObjectId);
            // TODO will use s3 object version parameter once multi version support is introduced.
            // kafkaMessageInternal.setS3ObjectVersion();
            kafkaMessageInternal.setMpfHeaderInternal(messageInternal.getMpfHeaderInternal());
            kafkaMessageInternal.setDnpMessageHeaderInternal(messageInternal.getDnpMessageHeaderInternal());
            return Single.just(kafkaMessageInternal);
        }) : Single.error(new NotFoundException("s3 putObject call returned an empty response."));
    }

    /**
     * Creates and Returns an Rx-enabled Aws S3Client w/ preconfigured DnpContextRx attributes
     *
     * @return {@link S3ClientRx}
     */
    protected S3ClientRx getS3ClientRx(DNPMessageHeaderInternal dnpMessageHeaderInternal) {
        Region region = clientConfig.getRegion();

        // Try to reuse client
        if (s3RxClientsByRegion.containsKey(region)) {
            return s3RxClientsByRegion.get(region);
        }

        S3ClientRx s3 = new S3ClientRxImpl(
                dnpMessageHeaderInternal.getDataSpace(),
                dnpMessageHeaderInternal.getAppName(),
                clientConfig,
                contextLogger);
        s3RxClientsByRegion.put(region, s3);
        return s3;
    }

    /**
     * Helper method to display input stream inline. Note to developers using this,
     * this will set the index of the stream to the end,
     * when saving a message to s3 it will have 0 length if this is used prior to the save call.
     *
     * @param inputStream the input stream to read from.
     * @throws IOException thrown if there is any read issues.\
     */
    private void displayTextInputStream(InputStream inputStream) throws IOException {
        // Read the text input stream one line at a time and display each line.
        BufferedReader reader = new BufferedReader(new InputStreamReader(inputStream));
        String line = null;
        while ((line = reader.readLine()) != null) {
            //TODO change log level to debug after testing.
            contextLogger.info(line);
        }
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
