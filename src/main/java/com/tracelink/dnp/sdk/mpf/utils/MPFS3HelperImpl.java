/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.worldview.factory.S3ClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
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

        EventHeaders eventHeaders = new HeadersImpl(headers, null).event();

        S3ClientRxBuilder bldr = new S3ClientRxBuilder();
        bldr.withVertx(vertx)
            .withModuleContext(moduleContext)
            .withEventHeaders(eventHeaders)
            .withContextLogger(contextLogger);
//          TODO: find a way to get a policyClient and a tokenClient
//            .withPolicyClientRx(dnpContextRx.policy())
//            .withWvAccessControls(WvAccessControls.create(tokenClient,
//                                                          moduleContext.isLinking(),
//                                                          moduleContext.getLinkingOff()));

        S3ClientRx s3Client = new S3ClientRxFactory(bldr).createClient();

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
        EventHeaders eventHeaders = new HeadersImpl(headers, null).event();

        S3ClientRxBuilder bldr = new S3ClientRxBuilder();
        bldr.withVertx(vertx)
            .withModuleContext(moduleContext)
            .withEventHeaders(eventHeaders)
            .withContextLogger(contextLogger);
//          TODO: find a way to get a policyClient and a tokenClient
//            .withPolicyClientRx(dnpContextRx.policy())
//            .withWvAccessControls(WvAccessControls.create(tokenClient,
//                                                          moduleContext.isLinking(),
//                                                          moduleContext.getLinkingOff()));

        S3ClientRx s3Client = new S3ClientRxFactory(bldr).createClient();
        MPFKafkaMessageInternal kafkaMessageInternal =
                MessageUtils.createMpfKafkaMessageFromMessageInternal(messageInternal);
        return s3Client
                .putString(S3TypeEnum.DYNAMIC, kafkaMessageInternal.getS3ObjectId(), Json.encode(messageInternal))
                .flatMap(putObjectResponse -> Single.fromCallable(() -> kafkaMessageInternal));
    }

}
