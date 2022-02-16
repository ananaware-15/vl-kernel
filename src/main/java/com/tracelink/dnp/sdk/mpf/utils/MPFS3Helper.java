/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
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
import com.tracelink.dnp.utils.parser.JsonObject;

import io.micrometer.core.instrument.Timer;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;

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
     * Retrieves the MPF Message from s3.
     *
     * @param s3ObjectId  s3 id of object to get
     * @param headersV2   headers internal request object
     * @param contextReqs Required objects to create a context
     * @param dnpHeaders  dnp headers object
     * @return json string of object retrieved from s3
     */
/*    public Single<String> getMPFMessageFromS3(String s3ObjectId, HeadersInternalRequestHeaderV2 headersV2,
                                              MPFContextReqsCarrier contextReqs,
                                              DNPMessageHeaderInternal dnpHeaders) {
        Timer.Sample sample = Timer.start();
        return getS3Client(headersV2, contextReqs, dnpHeaders)
                .flatMap(s3Client -> s3Client.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, s3ObjectId)
                        .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer))
                        .switchIfEmpty(Single.error(new NotFoundException(S3_RETURNED_EMPTY_RESPONSE
                                + String.format(" for s3 object id: %s", s3ObjectId))))
                        .flatMap(responseBytes -> {
                            String responseString = new String(responseBytes);
                            contextLogger.debug(() -> "Response string from s3: " + MessageUtils
                                    .censorAuthZToken(responseString));
                            return Single.just(responseString);
                        }));
    }*/

    /**
     * {@inheritDoc}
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
     * Creates the s3 client.
     *
     * @param contextReqs          Required objects to create a context
     * @param kafkaMessageInternal Kafka message containing s3 metadata and header info.
     * @param headerV2             headers v2
     * @return single of s3 client
     */
    @Deprecated //TODO TLNK-39498 This is only used by MessageClientBase. Once that class is updated
    private Single<S3ClientRx> getS3Client(MPFContextReqsCarrier contextReqs,
                                           MPFKafkaMessageInternal kafkaMessageInternal,
                                           HeadersInternalRequestHeaderV2 headerV2) {
        return TLAuthzTokenFactory.getInstance().getTokenClient(
                        DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                                .withLogger(contextLogger)
                                .withModuleContext(moduleContext)
                                .withHeader(headerV2)
                                .withVaultKeyLoader(contextReqs.getVaultKeyLoader())
                                .withPrefixLookupManager(contextReqs.getPrefixLookupManager())
                                .withPolicyVerifier(contextReqs.getPolicyVerifier()))
                .map(tokenClient -> new S3ClientRxBuilder()
                        .withVertx(vertx)
                        .withModuleContext(moduleContext)
                        .withDnpHeaderData(DnpHeaderDataAdapter.from(getMessageHeaderInternalForS3Client(
                                kafkaMessageInternal.getDnpMessageHeaderInternal())))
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
     * Gets S3 client with MPF AuthZ token.
     *
     * @param headersV2   headers internal request object
     * @param contextReqs Required objects to create a context
     * @param dnpHeaders  dnp headers object
     * @return S3 client with AuthZ client
     */
    private Single<S3ClientRx> getS3Client(HeadersInternalRequestHeaderV2 headersV2,
                                           MPFContextReqsCarrier contextReqs,
                                           DNPMessageHeaderInternal dnpHeaders) {
        return TLAuthzTokenFactory.getInstance().getTokenClient(
                        DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                                .withLogger(contextLogger)
                                .withModuleContext(moduleContext)
                                .withHeader(headersV2)
                                .withVaultKeyLoader(contextReqs.getVaultKeyLoader())
                                .withPrefixLookupManager(contextReqs.getPrefixLookupManager())
                                .withPolicyVerifier(contextReqs.getPolicyVerifier()))
                .map(tokenClient -> new S3ClientRxBuilder().withVertx(vertx)
                        .withModuleContext(moduleContext)
                        .withDnpHeaderData(DnpHeaderDataAdapter.from(
                                getMessageHeaderInternalForS3Client(dnpHeaders)))
                        .withContextLogger(contextLogger)
                        // TODO(TLNK-22453): create a policyClient once MPF Authz support is available
                        .withPolicyClientRx(getPolicyClient())
                        .withWvAccessControls(WvAccessControls.create(
                                        tokenClient,
                                        moduleContext.isLinking(),
                                        moduleContext.getLinkingOff(),
                                        contextLogger,
                                        true
                                )
                        )
                ).map(bldr -> new S3ClientRxFactory(bldr).createClient());
    }

    /**
     * Saves the given MPF Message to s3.
     *
     */
    // @Deprecated //TODO TLNK-39498 This is only used by MessageClientBase. Once that class is updated
/*    public Single<MPFKafkaMessageInternal> saveMPFMessageToS3(MessageInternal messageInternal,
                                                              Timer.Sample sample, MPFContextReqsCarrier contextReqs,
                                                              HeadersInternalRequestHeaderV2 headerV2) {
        MPFKafkaMessageInternal kafkaMessageInternal =
                MessageUtils.createMpfKafkaMessageFromMessageInternal(messageInternal, contextLogger, moduleContext);

        return getS3Client(contextReqs, kafkaMessageInternal, headerV2)
                .flatMap(s3Client -> s3Client
                        .putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, kafkaMessageInternal.getS3ObjectId(),
                                Json.encode(messageInternal).getBytes())
                        .doOnEvent((resp, ex) -> sample.stop(s3WriteMetricTimer))
                        .flatMap(putObjectResponse -> Single.fromCallable(() -> kafkaMessageInternal)));
    }*/

    /**
     * Saves the given MPF Message to s3.
     *
     * @param messagePayloadJson    message payload json to store in s3
     * @param messageHeaderInternal dnp header object
     * @param messageProcessingId   message processing ID
     * @param version               version of the object being stored
     * @param headerV2              headers v2
     * @param contextReqs           context reqs
     * @return s3 id of the object that was stored
     */
/*    public Single<String> saveMPFMessageToS3(String messagePayloadJson,
                                             DNPMessageHeaderInternal messageHeaderInternal,
                                             String messageProcessingId, int version,
                                             HeadersInternalRequestHeaderV2 headerV2,
                                             MPFContextReqsCarrier contextReqs) {
        String s3ObjectId = MessageUtils.generateS3ObjectId(messageProcessingId, version);
        Timer.Sample sample = Timer.start();
        return getS3Client(headerV2, contextReqs, messageHeaderInternal)
                .flatMap(s3Client -> s3Client.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, s3ObjectId,
                                messagePayloadJson.getBytes()).doOnEvent((resp, ex) -> sample.stop(s3WriteMetricTimer))
                        .map(ign -> s3ObjectId));
    }*/

    /**
     * {@inheritDoc}
     */
    @Deprecated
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
     * {@inheritDoc}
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
