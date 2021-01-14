/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.factory.S3ClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;

import org.jetbrains.annotations.NotNull;

import io.reactivex.Maybe;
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
    }

    /**
     * Retrieves the MPF Message from s3.
     *
     * @param mpfKafkaMessageInternal kafka message containing s3 metadata and header info.
     * @param contextMaybe            Context with just the minimum required to retrieve from S3, stored in a Maybe
     * @param contextReqs             Required objects to create a context
     * @return a Single message internal from s3.
     */
    public Single<MessageInternal> getMPFMessageFromS3(MPFKafkaMessageInternal mpfKafkaMessageInternal,
                                                       Maybe<TLContext> contextMaybe,
                                                       MPFContextReqsCarrier contextReqs) {
        mpfKafkaMessageInternal.getDnpMessageHeaderInternal().setAppName(MPF_SYSTEM_NAME);

        return createS3ClientBuilder(mpfKafkaMessageInternal, contextMaybe, contextReqs)
                .flatMap(builder -> Single.just(new S3ClientRxFactory(builder).createClient()))
                .flatMap(s3Client -> {
                    String s3ObjectId = mpfKafkaMessageInternal.getS3ObjectId();

                    return s3Client.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, s3ObjectId)
                            .switchIfEmpty(Single.error(new NotFoundException(S3_RETURNED_EMPTY_RESPONSE
                                    + String.format(" for s3 object id: %s", s3ObjectId))))
                            .flatMap(responseBytes -> {
                                String responseString = new String(responseBytes);
                                // TODO change to debug after testing.
                                contextLogger.info("Response string from s3: " + responseString);
                                MessageInternal messageInternal = Json
                                        .decodeValue(responseString, MessageInternal.class);
                                return Single.just(messageInternal);
                            });
                });
    }

    /**
     * Build an S3 client with MPF AuthZ token.
     *
     * @param mpfKafkaMessageInternal Kafka message containing s3 metadata and header info.
     * @param contextMaybe            Context with just the minimum required to retrieve from S3, stored in a Maybe
     * @param contextReqs             Required objects to create a context
     * @return S3 client with AuthZ client
     */
    private Single<S3ClientRxBuilder> createS3ClientBuilder(MPFKafkaMessageInternal mpfKafkaMessageInternal,
                                                            Maybe<TLContext> contextMaybe,
                                                            MPFContextReqsCarrier contextReqs) {
        return contextMaybe
                .switchIfEmpty(Single.error(new MPFInternalServerErrorException("Fail to get DnpContextRx")))
                .map(DnpContextRx.class::cast)
                .flatMap(context -> {

                    return TLAuthzTokenFactory.getInstance().getTokenClient(
                        DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                                .withLogger(contextLogger)
                                .withModuleContext(moduleContext)
                                .withHeader(MessageUtils.getHeadersFromMessage(
                                        mpfKafkaMessageInternal.getDnpMessageHeaderInternal(),
                                        moduleContext))
                                .withVaultKeyLoader(contextReqs.getVaultKeyLoader())
                                .withOpaClient(contextReqs.getTlOpaClient())
                                .withPolicyLoader(contextReqs.getTlPolicyLoader()));
                })
                        .flatMap(tokenClient -> Single.just(new S3ClientRxBuilder().withVertx(vertx)
                                .withModuleContext(moduleContext)
                                .withDnpHeaderData(DnpHeaderDataAdapter
                                        .from(mpfKafkaMessageInternal.getDnpMessageHeaderInternal()))
                                .withContextLogger(contextLogger)
                                // TODO(TLNK-22453): create a policyClient once MPF Authz support is available
                                .withPolicyClientRx(getPolicyClient())
                                .withWvAccessControls(WvAccessControls.create(
                                        tokenClient,
                                        moduleContext.isLinking(),
                                        moduleContext.getLinkingOff()
                                        )
                                )
                        )
                );
    }

    /**
     * Create and initialize the VaultKeyLoader for retrieving from S3
     *
     * @param context Context for retrieving from S3
     * @return Ready to use VaultKeyLoader
     */
    @NotNull
    private VaultKeyLoader createVaultKeyLoader(DnpContextRx context) {
        contextLogger.info("VAULT CHUNGUS making a VaultKeyLoader");
        VaultKeyLoader loader = new VaultKeyLoader(vertx, context.transport().events(),
                context.configuration(), contextLogger);
        loader.initialize();
        contextLogger.info("VAULT CHUNGUS made a VaultKeyLoader " + loader + " with public key " + loader.getPublicKey()
                .get());
        return loader;
    }

    /**
     * Saves the given MPF Message to s3.
     *
     * @param messageInternal the internal s3 message to store.
     * @return a Single containing the put object response as a string
     */
    public Single<MPFKafkaMessageInternal> saveMPFMessageToS3(MessageInternal messageInternal) {
        messageInternal.getDnpMessageHeaderInternal().setAppName(MPF_SYSTEM_NAME);

        S3ClientRxBuilder bldr = new S3ClientRxBuilder();
        bldr.withVertx(vertx)
                .withModuleContext(moduleContext)
                .withDnpHeaderData(DnpHeaderDataAdapter.from(messageInternal.getDnpMessageHeaderInternal()))
                .withContextLogger(contextLogger)
                // TODO (TLNK-22453): create a policyClient and a tokenClient once MPF Authz support is available
                .withPolicyClientRx(getPolicyClient())
                .withWvAccessControls(WvAccessControls.create(null,
                        moduleContext.isLinking(),
                        moduleContext.getLinkingOff()));


        S3ClientRx s3Client = new S3ClientRxFactory(bldr).createClient();
        MPFKafkaMessageInternal kafkaMessageInternal =
                MessageUtils.createMpfKafkaMessageFromMessageInternal(messageInternal);
        return s3Client
                .putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, kafkaMessageInternal.getS3ObjectId(),
                        Json.encode(messageInternal).getBytes())
                .flatMap(putObjectResponse -> Single.fromCallable(() -> kafkaMessageInternal));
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
        };
    }

}
