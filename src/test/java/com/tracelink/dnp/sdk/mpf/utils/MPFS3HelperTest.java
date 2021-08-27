/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.factory.S3ClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackInternal;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.security.Keys;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.VertxOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;

import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.security.KeyPair;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl.S3_RETURNED_EMPTY_RESPONSE;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for MPFS3HelperImpl.
 * <p>
 * Create 10JUN2020
 *
 * @author jlaske
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Context.class, Clients.class, MPFS3HelperImpl.class, TLAuthzTokenFactory.class, VaultKeyLoader.class})
public class MPFS3HelperTest {

    private static final String MOCK_DEPLOYMENT_ID = "mockDeploymentId";
    private static final String MOCK_MODULE_NAME = "ammodule";
    private static final String MOCK_PROVIDER = "tracelink";
    private static final String MOCK_BUILD_NAME = "ambuild";
    private static final String MOCK_APPLICATION_NAME = "application-manager";

    private static final String MOCK_S3_BUCKET = "platinum-olymtest01-dnp-dynamic";
    private static final String MOCK_SEED_FILE_PATH = "seeddata/applicationmanagerdep-seed.json";
    private static final String MOCK_INITIAL_OUTBOUND_DATASPACE = "default";
    private static final String MOCK_INITIAL_OWNER = GlobalConstants.PROMETHEUS_OWNER_ID;

    public static final String MESSAGE_SERVICE = "application-manager:messageService1";
    public static final String MESSAGE_TYPE = "application-manager:messageType1:v1";
    public static final String PAYLOAD_SCHEMA_NAME = "application-manager:objectType:v1";
    public static final String DATASPACE = "dataspace";
    public static final String APP_NAME = "app-name";
    public static final String LICENSE_PLATE = "licensePlate";
    public static final String LOCALIZATION_CODE = "localizationCode";
    public static final String OWNER_ID = "ownerId";
    public static final String NETWORK_NODE_ID = "networkNodeId";
    private static final String PREFIX = "prefix";
    private static String messageProcessingId = "123456789";
    int historySize = 2;
    int stackSize = 2;

    private static ModuleContext moduleContext;
    private static Maybe<TLContext> contextMaybe;
    private static PrefixLookupManagerVertex prefixLookupManager;
    private static ContextLogger contextLogger;
    private static MPFS3HelperImpl mpfs3Helper;
    private static MPFS3HelperImpl spiedMpfs3Helper;
    private static S3ClientRx s3ClientRx;
    private static S3ClientRxFactory s3ClientRxFactory;
    private static Vertx vertx;
    private static MPFContextReqsCarrier contextReqs;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", MPFS3HelperTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", MPFS3HelperTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.fromConfig(config);
        contextLogger = mock(ContextLogger.class);
        vertx = mock(Vertx.class);
        doNothing().when(contextLogger).info(anyString(), any(Object.class));

        s3ClientRx = mock(S3ClientRxImpl.class);

        when(s3ClientRx.putUnmodeledObjectAsBytes(any(S3TypeEnum.class), anyString(), any())).thenReturn(getMockSinglePutObjectResponse());
        when(s3ClientRx.updateUnmodeledObjectAsBytes(any(S3TypeEnum.class), anyString(), any())).thenReturn(getMockSinglePutObjectResponse());

        when(s3ClientRx.getUnmodeledObjectAsBytes(any(S3TypeEnum.class), anyString())).thenReturn(getMockMaybeBytes());

        s3ClientRxFactory = mock(S3ClientRxFactory.class);
        whenNew(S3ClientRxFactory.class)
                .withArguments(any(S3ClientRxBuilder.class))
                .thenReturn(s3ClientRxFactory);

        when(s3ClientRxFactory.createClient()).thenReturn(s3ClientRx);

        DnpContextRxImpl contextMock = mock(DnpContextRxImpl.class);

        TransportClientRx transportMock = mock(TransportClientRxImpl.class);
        when(contextMock.transport()).thenReturn(transportMock);

        EventClientRx eventMock = mock(EventClientRxImpl.class);
        when(transportMock.events()).thenReturn(eventMock);

        VaultKeyLoader mockVaultLoader = PowerMockito.mock(VaultKeyLoader.class);
        PowerMockito.whenNew(VaultKeyLoader.class).withAnyArguments().thenReturn(mockVaultLoader);
        KeyPair keyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);
        Mockito.when(mockVaultLoader.getPublicKey()).thenReturn(Try.success(keyPair.getPublic()));

        TLAuthzTokenFactory mockFactory = mock(TLAuthzTokenFactory.class);
        mockStatic(TLAuthzTokenFactory.class);
        when(TLAuthzTokenFactory.getInstance()).thenReturn(mockFactory);

        TLAuthzTokenClient mockTokenClient = mock(TLAuthzTokenClient.class);
        when(mockFactory.getTokenClient(any())).thenReturn(Single.just(mockTokenClient));
        prefixLookupManager = mock(PrefixLookupManagerVertex.class);
        when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), anyBoolean(), any(DNPMessageHeaderInternal.class))).thenReturn(
                Single.just(Pair.of(new DNPMessageHeaderInternal(), PREFIX)));

        contextReqs = new MPFContextReqsCarrier(mock(VaultKeyLoader.class), prefixLookupManager,
                mock(PolicyVerifier.class), ContextPoolHelper::getGraalContextPoolForHandler);

        contextMaybe = Maybe.fromSingle(Single.just(contextMock));

        vertx = mock(Vertx.class);
        mpfs3Helper = new MPFS3HelperImpl(contextLogger, moduleContext, vertx);
        spiedMpfs3Helper = spy(mpfs3Helper);
    }

    @Test
    public void testRetrieveFromS3() {
        MessageInternal messageInternal = createMockMessageInternal();

        MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
        kafkaMessageInternal.setDnpMessageHeaderInternal(messageInternal.getDnpMessageHeaderInternal());
        kafkaMessageInternal.setMpfHeaderInternal(messageInternal.getMpfHeaderInternal());
        kafkaMessageInternal.setMpfContextInternal(messageInternal.getMpfContextInternal());
        kafkaMessageInternal.setS3ObjectId("123456789-1591904768144");
        kafkaMessageInternal.setS3ObjectVersion("");
        spiedMpfs3Helper.getMPFMessageFromS3(kafkaMessageInternal, contextReqs)
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: messageInternal: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(mi -> messageProcessingId.equals(mi.getMpfContextInternal().getMessageProcessingId()));
    }

    @Test
    public void testRetrieveFromS3BackwardCompatibilityFailure() {
        when(s3ClientRx.getUnmodeledObjectAsBytes(any(S3TypeEnum.class), anyString()))
                .thenReturn(getMockEmptyMaybeBytes())
                .thenReturn(getMockEmptyMaybeBytes());
        MessageInternal messageInternal = createMockMessageInternal();

        MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
        kafkaMessageInternal.setDnpMessageHeaderInternal(messageInternal.getDnpMessageHeaderInternal());
        kafkaMessageInternal.setMpfHeaderInternal(messageInternal.getMpfHeaderInternal());
        kafkaMessageInternal.setMpfContextInternal(messageInternal.getMpfContextInternal());
        kafkaMessageInternal.setS3ObjectId("123456789");
        kafkaMessageInternal.setS3ObjectVersion("");
        spiedMpfs3Helper.getMPFMessageFromS3(kafkaMessageInternal, contextReqs)
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: messageInternal: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertFailure(err -> err.getMessage().contains(S3_RETURNED_EMPTY_RESPONSE));
    }

    @Test
    public void testRetrieveFromS3BackwardCompatibility() {
        when(s3ClientRx.getUnmodeledObjectAsBytes(any(S3TypeEnum.class), anyString()))
                .thenReturn(getMockEmptyMaybeBytes())
                .thenReturn(getMockMaybeBytes());
        MessageInternal messageInternal = createMockMessageInternal();

        MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
        kafkaMessageInternal.setDnpMessageHeaderInternal(messageInternal.getDnpMessageHeaderInternal());
        kafkaMessageInternal.setMpfHeaderInternal(messageInternal.getMpfHeaderInternal());
        kafkaMessageInternal.setMpfContextInternal(messageInternal.getMpfContextInternal());
        kafkaMessageInternal.setS3ObjectId("123456789");
        kafkaMessageInternal.setS3ObjectVersion("");
        spiedMpfs3Helper.getMPFMessageFromS3(kafkaMessageInternal, contextReqs)
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: messageInternal: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(mi -> messageProcessingId.equals(mi.getMpfContextInternal().getMessageProcessingId()));
    }

    @Test
    public void testSaveToS3() {
        spiedMpfs3Helper.saveMPFMessageToS3(createMockMessageInternal())
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s.getS3ObjectId() + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(km -> km.getS3ObjectId().contains(messageProcessingId));
    }

    @Test
    public void testSaveToS3Version1() {
        spiedMpfs3Helper.saveMPFMessageToS3(createMockMessageInternal())
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s.getS3ObjectId() + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(km -> km.getS3ObjectId().contains(messageProcessingId));
        verify(s3ClientRx, times(1)).putUnmodeledObjectAsBytes(any(), any(), any());
    }

    @Test
    public void testSaveToS3Version2() {
        MessageInternal messageInternal = createMockMessageInternal();
        messageInternal.getMpfContextInternal().setVersion(2);
        spiedMpfs3Helper.saveMPFMessageToS3(messageInternal)
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s.getS3ObjectId() + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(km -> km.getS3ObjectId().contains(messageProcessingId));
        verify(s3ClientRx, times(1)).updateUnmodeledObjectAsBytes(any(), any(), any());
    }

    @Test
    public void testRetrieveFromS3Failure() {
        when(s3ClientRx.getUnmodeledObjectAsBytes(any(S3TypeEnum.class), anyString())).thenReturn(getMockEmptyMaybeBytes());

        MessageInternal messageInternal = createMockMessageInternal();

        MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
        kafkaMessageInternal.setDnpMessageHeaderInternal(messageInternal.getDnpMessageHeaderInternal());
        kafkaMessageInternal.setMpfHeaderInternal(messageInternal.getMpfHeaderInternal());
        kafkaMessageInternal.setMpfContextInternal(messageInternal.getMpfContextInternal());
        kafkaMessageInternal.setS3ObjectId("123456789-1591904768144");
        kafkaMessageInternal.setS3ObjectVersion("");
        spiedMpfs3Helper.getMPFMessageFromS3(kafkaMessageInternal, contextReqs)
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: messageInternal: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertFailure(err -> err.getMessage().contains(S3_RETURNED_EMPTY_RESPONSE));
    }

    @Test
    public void testSaveToS3Failure() {
        when(s3ClientRx.putUnmodeledObjectAsBytes(any(S3TypeEnum.class), anyString(), any()))
                .thenReturn(Single.error(new NotFoundException("No such key")));

        spiedMpfs3Helper.saveMPFMessageToS3(createMockMessageInternal())
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s.getS3ObjectId() + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertFailure(err -> "No such key".equals(err.getMessage()));
    }

    /**
     * Tests against a real s3 bucket.
     * Need to point to a valid s3 bucket that is accessible and need to comment out before each section.
     */
    @Ignore
    @Test
    public void testRealRetrieveFromS3() {
        VertxOptions options = new VertxOptions().setEventLoopPoolSize(1);
        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        ModuleContext moduleContext = ModuleContext.fromConfig(config);
        ContextLogger contextLogger = Utils.createStartUpLogger(MPFS3HelperTest.class, moduleContext);
        MPFS3HelperImpl mpfs3Helper = new MPFS3HelperImpl(contextLogger, moduleContext, vertx);

        MessageInternal messageInternal = createMockMessageInternal();

        MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
        kafkaMessageInternal.setDnpMessageHeaderInternal(messageInternal.getDnpMessageHeaderInternal());
        kafkaMessageInternal.setMpfHeaderInternal(messageInternal.getMpfHeaderInternal());
        kafkaMessageInternal.setS3ObjectId("123456789-1591994540476");
        kafkaMessageInternal.setS3ObjectVersion("");
        mpfs3Helper.getMPFMessageFromS3(kafkaMessageInternal, contextReqs)
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: messageInternal: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .subscribe();
    }

    /**
     * Tests against a real s3 bucket.
     * Need to point to a valid s3 bucket that is accessible and need to comment out before each section.
     */
    @Ignore
    @Test
    public void testRealSaveToS3() {
        VertxOptions options = new VertxOptions().setEventLoopPoolSize(1);
        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        ModuleContext moduleContext = ModuleContext.fromConfig(config);
        ContextLogger contextLogger = Utils.createStartUpLogger(MPFS3HelperTest.class, moduleContext);
        MPFS3HelperImpl mpfs3Helper = new MPFS3HelperImpl(contextLogger, moduleContext, vertx);

        mpfs3Helper.saveMPFMessageToS3(createMockMessageInternal())
                .flatMap(Single::just)
                // Use the s3ObjectId provided here to retrieve the message by in the retrieve test.
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s.getS3ObjectId() + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .subscribe();
    }

    /**************
     * Helper methods
     */

    private static Map<String, Object> getMockDefaultConfigMap() {
        Map<String, Object> defaultConfigMap = new HashMap<>();
        Map<String, Object> moduleConfigMap = new HashMap<>();
        moduleConfigMap.put("s3bucket", MOCK_S3_BUCKET);
        moduleConfigMap.put("seedFilePath", MOCK_SEED_FILE_PATH);
        moduleConfigMap.put("initialOutboundDataSpace", MOCK_INITIAL_OUTBOUND_DATASPACE);
        moduleConfigMap.put("initialOwner", MOCK_INITIAL_OWNER);
        defaultConfigMap.put("deploymentId", MOCK_DEPLOYMENT_ID);
        defaultConfigMap.put("moduleName", MOCK_MODULE_NAME);
        defaultConfigMap.put("provider", MOCK_PROVIDER);
        defaultConfigMap.put("buildName", MOCK_BUILD_NAME);
        defaultConfigMap.put("appName", MOCK_APPLICATION_NAME);
        defaultConfigMap.put("moduleConfigMap", moduleConfigMap);
        return defaultConfigMap;
    }

    private static Single<PutObjectResponse> getMockSinglePutObjectResponse() {
        PutObjectResponse putObjectResponse = PutObjectResponse.builder()
                .eTag("123")
                .build();
        return Single.just(putObjectResponse);
    }

    private static Maybe<byte[]> getMockMaybeBytes() {
        return Maybe.just(messageInternalAsString.getBytes());
    }

    private static Single<PutObjectResponse> getMockEmptyMaybePutObjectResponse() {
        return Single.just(null);
    }

    private static Maybe<byte[]> getMockEmptyMaybeBytes() {
        return Maybe.empty();
    }

    private MessageInternal createMockMessageInternal() {
        MPFContextInternal mpfContextInternal = createMockMPFContextInternal();
        MPFHeaderInternal mpfHeaderInternal = createMockMPFHeaderInternal();
        DNPMessageHeaderInternal dnpMessageHeaderInternal = createMockDNPMessageHeaderInternal();

        MessageInternal messageInternal = new MessageInternal();
        messageInternal.setMpfContextInternal(mpfContextInternal);
        messageInternal.setMpfHeaderInternal(mpfHeaderInternal);
        messageInternal.setDnpMessageHeaderInternal(dnpMessageHeaderInternal);
        messageInternal.setPayload("{\n"
                + "  \"$schema\" : \"http://json-schema.org/draft-04/schema#\",\n"
                + "  \"title\" : \"analytics:browse-analyticsTransactionIdentifierType-response:v1\",\n"
                + "  \"type\" : \"object\",\n"
                + "  \"javaInterfaces\" : [ \"com.tracelink.dnp.api.TLObject\" ],\n"
                + "  \"properties\" : {\n"
                + "    \"result\" : {\n"
                + "      \"title\" : \"Result\",\n"
                + "      \"description\" : \"String result\",\n"
                + "      \"type\" : \"string\"\n"
                + "    }\n"
                + "  },\n"
                + "  \"required\" : [ \"result\" ]\n"
                + "}");
        return messageInternal;
    }

    private MPFContextInternal createMockMPFContextInternal() {
        MPFHistoryInternal mpfHistoryInternal = createMockMPFHistoryInternal();
        MPFStackInternal mpfStackInternal = createMockMPFStackInternal();

        MPFContextInternal mpfContextInternal = new MPFContextInternal();
        mpfContextInternal.setMpfHistoryInternal(mpfHistoryInternal);
        mpfContextInternal.setMpfStackInternal(mpfStackInternal);
        mpfContextInternal.setMessageProcessingId(messageProcessingId);
        return mpfContextInternal;
    }

    private MPFHistoryInternal createMockMPFHistoryInternal() {
        List<MPFHistoryEntryInternal> historyList = createMockMPFHistoryEntryInternalList();
        MPFHistoryInternal mpfHistoryInternal = new MPFHistoryInternal();
        mpfHistoryInternal.setHistory(historyList);
        return mpfHistoryInternal;
    }

    private List<MPFHistoryEntryInternal> createMockMPFHistoryEntryInternalList() {

        List<MPFHistoryEntryInternal> historyList = new ArrayList<>();
        for (int i = 0; i < historySize; i++) {
            MPFHeaderInternal mpfHeaderInternal = createMockMPFHeaderInternal();
            MPFHistoryEntryInternal mpfHistoryEntryInternal = new MPFHistoryEntryInternal();
            mpfHistoryEntryInternal.setMpfHeader(mpfHeaderInternal);
            mpfHistoryEntryInternal.setSequenceNumber(i + 1);
            mpfHistoryEntryInternal.setConsumedTime(1l);
            mpfHistoryEntryInternal.setProcessTime(1l);
            mpfHistoryEntryInternal.setPublishTime(1l);
            historyList.add(mpfHistoryEntryInternal);
        }
        return historyList;
    }

    private MPFStackInternal createMockMPFStackInternal() {
        List<MPFStackEntryInternal> stackInternalList = createMockMPFStackEntryInternalList();
        MPFStackInternal mpfStackInternal = new MPFStackInternal();
        mpfStackInternal.setStack(stackInternalList);
        return mpfStackInternal;
    }

    private List<MPFStackEntryInternal> createMockMPFStackEntryInternalList() {

        List<MPFStackEntryInternal> stackEntryInternalList = new ArrayList<>();
        MPFStackEntryInternal mpfStackEntryInternal = new MPFStackEntryInternal();
        mpfStackEntryInternal.setMessageClass(MPFMessageClass.START_MESSAGE_PROCESSING);
        mpfStackEntryInternal.setSequenceNumber(1);
        mpfStackEntryInternal.setInputMessgeType(MESSAGE_TYPE);
        mpfStackEntryInternal.setReturnMessageService(MESSAGE_SERVICE);
        stackEntryInternalList.add(mpfStackEntryInternal);
        for (int i = 1; i < stackSize; i++) {
            mpfStackEntryInternal = new MPFStackEntryInternal();
            mpfStackEntryInternal.setMessageClass(MPFMessageClass.FACT);
            mpfStackEntryInternal.setSequenceNumber(i + 1);
            mpfStackEntryInternal.setInputMessgeType(MESSAGE_TYPE);
            mpfStackEntryInternal.setReturnMessageService(MESSAGE_SERVICE);
            stackEntryInternalList.add(mpfStackEntryInternal);
        }
        return stackEntryInternalList;
    }

    private MPFHeaderInternal createMockMPFHeaderInternal() {
        MPFHeaderInternal mpfHeaderInternal = new MPFHeaderInternal();
        mpfHeaderInternal.setMessageClass(MPFMessageClass.START_MESSAGE_PROCESSING);
        mpfHeaderInternal.setInputMessageType(MESSAGE_TYPE);
        mpfHeaderInternal.setMessageKeyId("1");
        mpfHeaderInternal.setDestinationMessageService(MESSAGE_SERVICE);
        mpfHeaderInternal.setPayloadSchemaName(PAYLOAD_SCHEMA_NAME);
        mpfHeaderInternal.setPublishTime(1l);
        mpfHeaderInternal.setNeedSkip(false);
        return mpfHeaderInternal;
    }

    private DNPMessageHeaderInternal createMockDNPMessageHeaderInternal() {
        DNPMessageHeaderInternal dnpMessageHeaderInternal = new DNPMessageHeaderInternal();
        dnpMessageHeaderInternal.setDataSpace(DATASPACE);
        dnpMessageHeaderInternal.setPublishingAppName(APP_NAME);
        dnpMessageHeaderInternal.setLicensePlate(LICENSE_PLATE);
        dnpMessageHeaderInternal.setLocalizationCode(LOCALIZATION_CODE);
        dnpMessageHeaderInternal.setOwnerId(OWNER_ID);
        dnpMessageHeaderInternal.setNetworkNodeId(NETWORK_NODE_ID);
        return dnpMessageHeaderInternal;
    }

    static String messageInternalAsString = "{\n"
            + "\t\"mpfContextInternal\": {\n"
            + "\t\t\"messageProcessingId\": \"123456789\",\n"
            + "\t\t\"mpfHistoryInternal\": {\n"
            + "\t\t\t\"history\": [{\n"
            + "\t\t\t\t\"sequenceNumber\": 1,\n"
            + "\t\t\t\t\"mpfHeader\": {\n"
            + "\t\t\t\t\t\"inputMessageType\": \"application-manager:messageType1:v1\",\n"
            + "\t\t\t\t\t\"messageKeyId\": \"1\",\n"
            + "\t\t\t\t\t\"messageClass\": \"START_MESSAGE_PROCESSING\",\n"
            + "\t\t\t\t\t\"destinationMessageService\": \"application-manager:messageService1\",\n"
            + "\t\t\t\t\t\"payloadSchemaName\": \"application-manager:objectType:v1\",\n"
            + "\t\t\t\t\t\"publishTime\": 1,\n"
            + "\t\t\t\t\t\"consumedTime\": 0,\n"
            + "\t\t\t\t\t\"needSkip\": false\n"
            + "\t\t\t\t},\n"
            + "\t\t\t\t\"publishTime\": 1,\n"
            + "\t\t\t\t\"consumedTime\": 1,\n"
            + "\t\t\t\t\"processTime\": 1\n"
            + "\t\t\t}, {\n"
            + "\t\t\t\t\"sequenceNumber\": 2,\n"
            + "\t\t\t\t\"mpfHeader\": {\n"
            + "\t\t\t\t\t\"inputMessageType\": \"application-manager:messageType1:v1\",\n"
            + "\t\t\t\t\t\"messageKeyId\": \"1\",\n"
            + "\t\t\t\t\t\"messageClass\": \"START_MESSAGE_PROCESSING\",\n"
            + "\t\t\t\t\t\"destinationMessageService\": \"application-manager:messageService1\",\n"
            + "\t\t\t\t\t\"payloadSchemaName\": \"application-manager:objectType:v1\",\n"
            + "\t\t\t\t\t\"publishTime\": 1,\n"
            + "\t\t\t\t\t\"consumedTime\": 0,\n"
            + "\t\t\t\t\t\"needSkip\": false\n"
            + "\t\t\t\t},\n"
            + "\t\t\t\t\"publishTime\": 1,\n"
            + "\t\t\t\t\"consumedTime\": 1,\n"
            + "\t\t\t\t\"processTime\": 1\n"
            + "\t\t\t}]\n"
            + "\t\t},\n"
            + "\t\t\"mpfStackInternal\": {\n"
            + "\t\t\t\"stack\": [{\n"
            + "\t\t\t\t\"sequenceNumber\": 1,\n"
            + "\t\t\t\t\"messageClass\": \"START_MESSAGE_PROCESSING\",\n"
            + "\t\t\t\t\"inputMessgeType\": \"application-manager:messageType1:v1\",\n"
            + "\t\t\t\t\"returnMessageService\": \"application-manager:messageService1\"\n"
            + "\t\t\t}, {\n"
            + "\t\t\t\t\"sequenceNumber\": 2,\n"
            + "\t\t\t\t\"messageClass\": \"FACT\",\n"
            + "\t\t\t\t\"inputMessgeType\": \"application-manager:messageType1:v1\",\n"
            + "\t\t\t\t\"returnMessageService\": \"application-manager:messageService1\"\n"
            + "\t\t\t}]\n"
            + "\t\t}\n"
            + "\t},\n"
            + "\t\"mpfHeaderInternal\": {\n"
            + "\t\t\"inputMessageType\": \"application-manager:messageType1:v1\",\n"
            + "\t\t\"messageKeyId\": \"1\",\n"
            + "\t\t\"messageClass\": \"START_MESSAGE_PROCESSING\",\n"
            + "\t\t\"destinationMessageService\": \"application-manager:messageService1\",\n"
            + "\t\t\"payloadSchemaName\": \"application-manager:objectType:v1\",\n"
            + "\t\t\"publishTime\": 1,\n"
            + "\t\t\"consumedTime\": 0,\n"
            + "\t\t\"needSkip\": false\n"
            + "\t},\n"
            + "\t\"dnpMessageHeaderInternal\": {\n"
            + "\t\t\"licensePlate\": \"licensePlate\",\n"
            + "\t\t\"localizationCode\": \"localizationCode\",\n"
            + "\t\t\"ownerId\": \"ownerId\",\n"
            + "\t\t\"networkNodeId\": \"networkNodeId\",\n"
            + "\t\t\"publishingAppName\": \"app-name\",\n"
            + "\t\t\"dataSpace\": \"dataspace\"\n"
            + "\t},\n"
            + "\t\"payload\": \"{\\n  \\\"$schema\\\" : \\\"http://json-schema.org/draft-04/schema#\\\",\\n  \\\"title\\\" : \\\"analytics:browse-analyticsTransactionIdentifierType-response:v1\\\",\\n  \\\"type\\\" : \\\"object\\\",\\n  \\\"javaInterfaces\\\" : [ \\\"com.tracelink.dnp.api.TLObject\\\" ],\\n  \\\"properties\\\" : {\\n    \\\"result\\\" : {\\n      \\\"title\\\" : \\\"Result\\\",\\n      \\\"description\\\" : \\\"String result\\\",\\n      \\\"type\\\" : \\\"string\\\"\\n    }\\n  },\\n  \\\"required\\\" : [ \\\"result\\\" ]\\n}\"\n"
            + "}";
}

