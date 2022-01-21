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
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.factory.S3ClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.MPFConsumer;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.MPF_SYSTEM_NAME;

/**
 * Mpf s3 helper class handles retrieving and storing mpf messages to and from s3.
 * <p>
 * Created 10JUN2020
 *
 * @author jlaske
 */
public class MPFS3HelperImpl implements MPFS3Helper {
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
    public MPFS3HelperImpl(ContextLogger contextLogger, ModuleContext moduleContext, Vertx vertx) {
        this.moduleContext = moduleContext;
        this.contextLogger = contextLogger;
        this.vertx = vertx;

        //Metrics
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        s3ReadMetricTimer = metricRegistry.timer(MPFConsumer.class, "s3.read.request.latency");
        s3WriteMetricTimer = metricRegistry.timer(MPFConsumer.class, "s3.write.request.latency");
    }

    /**
     * Retrieves the MPF Message from s3.
     *
     * @param mpfKafkaMessageInternal kafka message containing s3 metadata and header info.
     * @param contextReqs             Required objects to create a context
     * @param sample                  the timer sample
     * @return a Single message internal from s3.
     */
    public Single<MessageInternal> getMPFMessageFromS3(MPFKafkaMessageInternal mpfKafkaMessageInternal,
                                                       MPFContextReqsCarrier contextReqs,
                                                       Timer.Sample sample) {
        return getS3Client(contextReqs, mpfKafkaMessageInternal)
                .flatMap(s3Client -> {
                    String s3ObjectId = mpfKafkaMessageInternal.getS3ObjectId();

                    return s3Client.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, s3ObjectId)
                            .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer))
                            .switchIfEmpty(Single.error(new NotFoundException(S3_RETURNED_EMPTY_RESPONSE
                                    + String.format(" for s3 object id: %s", s3ObjectId))))
                            .flatMap(responseBytes -> {
                                String responseString = new String(responseBytes);
                                contextLogger.debug(() -> "Response string from s3: " + MessageUtils
                                        .censorAuthZToken(responseString));
                                MessageInternal messageInternal = Json
                                        .decodeValue(responseString, MessageInternal.class);
                                return Single.just(messageInternal);
                            });
                });
    }

    /**
     * {@inheritDoc}
     */
    public Single<MessageInternal> getMPFMessageFromS3(MPFKafkaMessageInternal mpfKafkaMessageInternal,
                                                       MPFS3Client mpfs3Client,
                                                       Timer.Sample sample) {
        String s3ObjectId = mpfKafkaMessageInternal.getS3ObjectId();
        return mpfs3Client.readFromS3(s3ObjectId, mpfKafkaMessageInternal.getDnpMessageHeaderInternal().getDataSpace())
                .doOnEvent((resp, ex) -> sample.stop(s3ReadMetricTimer))
                .map(responseBytes -> {
                    String responseString = new String(responseBytes.asByteArray());
                    contextLogger.debug(() -> "Response string from s3: " + MessageUtils
                            .censorAuthZToken(responseString));
                    return Json.decodeValue(responseString, MessageInternal.class);
                });
    }

    /**
     * Saves the given MPF Message to s3.
     *
     * @param messageInternal the internal s3 message to store.
     * @param sample          the timer sample
     * @param contextReqs     context reqs
     * @return a Single containing the put object response as a string
     */
    public Single<MPFKafkaMessageInternal> saveMPFMessageToS3(MessageInternal messageInternal,
                                                              Timer.Sample sample, MPFContextReqsCarrier contextReqs) {
        MPFKafkaMessageInternal kafkaMessageInternal =
                MessageUtils.createMpfKafkaMessageFromMessageInternal(messageInternal, contextLogger, moduleContext);

        return getS3Client(contextReqs, kafkaMessageInternal)
                .flatMap(s3Client -> s3Client
                .putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, kafkaMessageInternal.getS3ObjectId(),
                        Json.encode(messageInternal).getBytes())
                        .observeOn(MPFExecutorUtils.getConsumerThreadPool())
                .doOnEvent((resp, ex) -> sample.stop(s3WriteMetricTimer))
                .flatMap(putObjectResponse -> Single.fromCallable(() -> kafkaMessageInternal)));
    }

    /**
     * {@inheritDoc}
     */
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
     * Creates the s3 client.
     *
     * @param contextReqs          Required objects to create a context
     * @param kafkaMessageInternal Kafka message containing s3 metadata and header info.
     * @return single of s3 client
     */
    private Single<S3ClientRx> getS3Client(MPFContextReqsCarrier contextReqs,
                                           MPFKafkaMessageInternal kafkaMessageInternal) {
        return TLAuthzTokenFactory.getInstance().getTokenClient(
                        DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                                .withLogger(contextLogger)
                                .withModuleContext(moduleContext)
                                .withHeader(MessageUtils.getHeadersFromMessage(kafkaMessageInternal, moduleContext))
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
