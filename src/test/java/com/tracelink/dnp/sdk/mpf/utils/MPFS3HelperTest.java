/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.ModuleContext;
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
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.VertxOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;
import static org.powermock.api.mockito.PowerMockito.doReturn;

/**
 * Test class for MPFS3HelperImpl.
 *
 * Create 10JUN2020
 * @author jlaske
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Context.class, Clients.class})
public class MPFS3HelperTest {

    private static final String MOCK_DEPLOYMENT_ID = "mockDeploymentId";
    private static final String MOCK_MODULE_NAME = "ammodule";
    private static final String MOCK_PROVIDER = "tracelink";
    private static final String MOCK_BUILD_NAME = "ambuild";
    private static final String MOCK_APPLICATION_NAME = "application-manager";

    private static final String MOCK_S3_BUCKET = "platinum-olymtest01-dnp-dynamic";
    private static final String MOCK_SEED_FILE_PATH = "seeddata/applicationmanagerdep-seed.json";
    private static final String MOCK_INITIAL_OUTBOUND_DATASPACE = "default";
    private static final String MOCK_INITIAL_OWNER = "prometheus";

    public static final String MESSAGE_SERVICE = "application-manager:messageService1";
    public static final String MESSAGE_TYPE = "application-manager:messageType1:v1";
    public static final String PAYLOAD_SCHEMA_NAME = "application-manager:objectType:v1";
    public static final String DATASPACE = "dataspace";
    public static final String APP_NAME = "app-name";
    public static final String LICENSE_PLATE = "licensePlate";
    public static final String LOCALIZATION_CODE = "localizationCode";
    public static final String OWNER_ID = "ownerId";
    public static final String NETWORK_NODE_ID = "networkNodeId";
    private static String messageProcessingId = "123456789";
    int historySize = 2;
    int stackSize = 2;

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3HelperImpl mpfs3Helper;
    private static MPFS3HelperImpl spiedMpfs3Helper;
    private static S3ClientRx s3ClientRx;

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
    public void beforeEach() {
        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.fromConfig(config);
        contextLogger = mock(ContextLogger.class);
        doNothing().when(contextLogger).info(anyString(), any(Object.class));

        s3ClientRx = mock(S3ClientRxImpl.class);
        when(s3ClientRx.putObject(any(S3TypeEnum.class), anyString(), any(InputStream.class))).thenReturn(getMockMaybePutObjectResponse());
        when(s3ClientRx.getObject(any(S3TypeEnum.class), anyString())).thenReturn(getMockMaybeResponseBytes());

        mpfs3Helper = new MPFS3HelperImpl(contextLogger, moduleContext);
        spiedMpfs3Helper = spy(mpfs3Helper);

        doReturn(s3ClientRx).when(spiedMpfs3Helper).getS3ClientRx(any(DNPMessageHeaderInternal.class));
    }

    @Test
    public void testRetrieveFromS3() {
        MessageInternal messageInternal = createMockMessageInternal();

        MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
        kafkaMessageInternal.setDnpMessageHeaderInternal(messageInternal.getDnpMessageHeaderInternal());
        kafkaMessageInternal.setMpfHeaderInternal(messageInternal.getMpfHeaderInternal());
        kafkaMessageInternal.setS3ObjectId("123456789-1591904768144");
        kafkaMessageInternal.setS3ObjectVersion("");
        spiedMpfs3Helper.getMPFMessageFromS3(kafkaMessageInternal)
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
    public void testRetrieveFromS3Failure() {
        when(s3ClientRx.getObject(any(S3TypeEnum.class), anyString())).thenReturn(getMockEmptyMaybeResponseBytes());

        MessageInternal messageInternal = createMockMessageInternal();

        MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
        kafkaMessageInternal.setDnpMessageHeaderInternal(messageInternal.getDnpMessageHeaderInternal());
        kafkaMessageInternal.setMpfHeaderInternal(messageInternal.getMpfHeaderInternal());
        kafkaMessageInternal.setS3ObjectId("123456789-1591904768144");
        kafkaMessageInternal.setS3ObjectVersion("");
        spiedMpfs3Helper.getMPFMessageFromS3(kafkaMessageInternal)
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: messageInternal: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertFailure(err -> {
                    System.out.println("error encountered: " + err.toString());
                    return "java.util.NoSuchElementException".equals(err.toString());
                });
    }

    @Test
    public void testSaveToS3Failure() {
        when(s3ClientRx.putObject(any(S3TypeEnum.class), anyString(), any(InputStream.class))).thenReturn(getMockEmptyMaybePutObjectResponse());

        spiedMpfs3Helper.saveMPFMessageToS3(createMockMessageInternal())
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s.getS3ObjectId() + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertFailure(err -> {
                    System.out.println("error encountered: " + err.toString());
                    return "java.util.NoSuchElementException".equals(err.toString());
                });
    }


    /**
     * Tests against a real s3 bucket.
     * Need to point to a valid s3 bucket that is accessible.
     */
    @Ignore
    @Test
    public void testRealRetrieveFromS3() {
        VertxOptions options = new VertxOptions().setEventLoopPoolSize(1);
        Vertx vertx = io.vertx.reactivex.core.Vertx.vertx(options);
        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        ModuleContext moduleContext = ModuleContext.fromConfig(config);
        ContextLogger contextLogger = Utils.createStartUpLogger(vertx, MPFS3HelperTest.class, moduleContext);
        MPFS3HelperImpl mpfs3Helper = new MPFS3HelperImpl(contextLogger, moduleContext);

        MessageInternal messageInternal = createMockMessageInternal();

        MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
        kafkaMessageInternal.setDnpMessageHeaderInternal(messageInternal.getDnpMessageHeaderInternal());
        kafkaMessageInternal.setMpfHeaderInternal(messageInternal.getMpfHeaderInternal());
        kafkaMessageInternal.setS3ObjectId("123456789-1591904768144");
        kafkaMessageInternal.setS3ObjectVersion("");
        mpfs3Helper.getMPFMessageFromS3(kafkaMessageInternal)
        .flatMap(Single::just)
        .doOnSuccess(s -> System.out.println("retrieve succeeded: messageInternal: " + Json.encode(s).get()))
        .doOnError(e -> System.out.println("error encountered: " + e))
        .subscribe();
    }

    /**
     * Tests against a real s3 bucket.
     * Need to point to a valid s3 bucket that is accessible.
     */
    @Ignore
    @Test
    public void testRealSaveToS3() {
        VertxOptions options = new VertxOptions().setEventLoopPoolSize(1);
        Vertx vertx = io.vertx.reactivex.core.Vertx.vertx(options);
        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        ModuleContext moduleContext = ModuleContext.fromConfig(config);
        ContextLogger contextLogger = Utils.createStartUpLogger(vertx, MPFS3HelperTest.class, moduleContext);
        MPFS3HelperImpl mpfs3Helper = new MPFS3HelperImpl(contextLogger, moduleContext);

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

    private static Maybe<PutObjectResponse> getMockMaybePutObjectResponse(){
        PutObjectResponse putObjectResponse = PutObjectResponse.builder()
                .eTag("123")
                .build();
        return Maybe.just(putObjectResponse);
    }

    private static Maybe<ResponseBytes<GetObjectResponse>>getMockMaybeResponseBytes() {
        GetObjectResponse getObjectResponse = GetObjectResponse.builder()
                .eTag("123")
                .build();
        ResponseBytes<GetObjectResponse> responseBytes = ResponseBytes.fromByteArray(getObjectResponse, messageInternalAsBytes);
        return Maybe.just(responseBytes);
    }

    private static Maybe<PutObjectResponse> getMockEmptyMaybePutObjectResponse(){
        return Maybe.empty();
    }

    private static Maybe<ResponseBytes<GetObjectResponse>>getMockEmptyMaybeResponseBytes() {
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
        for(int i = 0; i < historySize; i++) {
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
        for(int i = 1; i < stackSize; i++) {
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
        dnpMessageHeaderInternal.setAppName(APP_NAME);
        dnpMessageHeaderInternal.setLicensePlate(LICENSE_PLATE);
        dnpMessageHeaderInternal.setLocalizationCode(LOCALIZATION_CODE);
        dnpMessageHeaderInternal.setOwnerId(OWNER_ID);
        dnpMessageHeaderInternal.setNetworkNodeId(NETWORK_NODE_ID);
        return dnpMessageHeaderInternal;
    }

    static String messageInternalAsHexString =
            "7b0a09226d7066436f6e74657874496e7465726e616c223a207b0a0909226d65737361676550726f63657373696e674964223a2022313233343536373839222c0a0909226d7066486973746f7279496e7465726e616c223a207b0a09090922686973746f7279223a205b7b0a090909092273657175656e63654e756d626572223a20312c0a09090909226d7066486561646572223a207b0a090909090922696e7075744d65737361676554797065223a20226170706c69636174696f6e2d6d616e616765723a6d65737361676554797065313a7631222c0a0909090909226d6573736167654b65794964223a202231222c0a0909090909226d657373616765436c617373223a202253544152545f4d4553534147455f50524f43455353494e47222c0a09090909092264657374696e6174696f6e4d65737361676553657276696365223a20226170706c69636174696f6e2d6d616e616765723a6d6573736167655365727669636531222c0a0909090909227061796c6f6164536368656d614e616d65223a20226170706c69636174696f6e2d6d616e616765723a6f626a656374547970653a7631222c0a0909090909227075626c69736854696d65223a20312c0a090909090922636f6e73756d656454696d65223a20302c0a0909090909226e656564536b6970223a2066616c73650a090909097d2c0a09090909227075626c69736854696d65223a20312c0a0909090922636f6e73756d656454696d65223a20312c0a090909092270726f6365737354696d65223a20310a0909097d2c207b0a090909092273657175656e63654e756d626572223a20322c0a09090909226d7066486561646572223a207b0a090909090922696e7075744d65737361676554797065223a20226170706c69636174696f6e2d6d616e616765723a6d65737361676554797065313a7631222c0a0909090909226d6573736167654b65794964223a202231222c0a0909090909226d657373616765436c617373223a202253544152545f4d4553534147455f50524f43455353494e47222c0a09090909092264657374696e6174696f6e4d65737361676553657276696365223a20226170706c69636174696f6e2d6d616e616765723a6d6573736167655365727669636531222c0a0909090909227061796c6f6164536368656d614e616d65223a20226170706c69636174696f6e2d6d616e616765723a6f626a656374547970653a7631222c0a0909090909227075626c69736854696d65223a20312c0a090909090922636f6e73756d656454696d65223a20302c0a0909090909226e656564536b6970223a2066616c73650a090909097d2c0a09090909227075626c69736854696d65223a20312c0a0909090922636f6e73756d656454696d65223a20312c0a090909092270726f6365737354696d65223a20310a0909097d5d0a09097d2c0a0909226d7066537461636b496e7465726e616c223a207b0a09090922737461636b223a205b7b0a090909092273657175656e63654e756d626572223a20312c0a09090909226d657373616765436c617373223a202253544152545f4d4553534147455f50524f43455353494e47222c0a0909090922696e7075744d657373676554797065223a20226170706c69636174696f6e2d6d616e616765723a6d65737361676554797065313a7631222c0a090909092272657475726e4d65737361676553657276696365223a20226170706c69636174696f6e2d6d616e616765723a6d6573736167655365727669636531220a0909097d2c207b0a090909092273657175656e63654e756d626572223a20322c0a09090909226d657373616765436c617373223a202246414354222c0a0909090922696e7075744d657373676554797065223a20226170706c69636174696f6e2d6d616e616765723a6d65737361676554797065313a7631222c0a090909092272657475726e4d65737361676553657276696365223a20226170706c69636174696f6e2d6d616e616765723a6d6573736167655365727669636531220a0909097d5d0a09097d0a097d2c0a09226d7066486561646572496e7465726e616c223a207b0a090922696e7075744d65737361676554797065223a20226170706c69636174696f6e2d6d616e616765723a6d65737361676554797065313a7631222c0a0909226d6573736167654b65794964223a202231222c0a0909226d657373616765436c617373223a202253544152545f4d4553534147455f50524f43455353494e47222c0a09092264657374696e6174696f6e4d65737361676553657276696365223a20226170706c69636174696f6e2d6d616e616765723a6d6573736167655365727669636531222c0a0909227061796c6f6164536368656d614e616d65223a20226170706c69636174696f6e2d6d616e616765723a6f626a656374547970653a7631222c0a0909227075626c69736854696d65223a20312c0a090922636f6e73756d656454696d65223a20302c0a0909226e656564536b6970223a2066616c73650a097d2c0a0922646e704d657373616765486561646572496e7465726e616c223a207b0a0909226c6963656e7365506c617465223a20226c6963656e7365506c617465222c0a0909226c6f63616c697a6174696f6e436f6465223a20226c6f63616c697a6174696f6e436f6465222c0a0909226f776e65724964223a20226f776e65724964222c0a0909226e6574776f726b4e6f64654964223a20226e6574776f726b4e6f64654964222c0a0909226170704e616d65223a20226170702d6e616d65222c0a090922646174615370616365223a2022646174617370616365220a097d2c0a09227061796c6f6164223a20227b5c6e20205c2224736368656d615c22203a205c22687474703a2f2f6a736f6e2d736368656d612e6f72672f64726166742d30342f736368656d61235c222c5c6e20205c227469746c655c22203a205c22616e616c79746963733a62726f7773652d616e616c79746963735472616e73616374696f6e4964656e746966696572547970652d726573706f6e73653a76315c222c5c6e20205c22747970655c22203a205c226f626a6563745c222c5c6e20205c226a617661496e74657266616365735c22203a205b205c22636f6d2e74726163656c696e6b2e646e702e6170692e544c4f626a6563745c22205d2c5c6e20205c2270726f706572746965735c22203a207b5c6e202020205c22726573756c745c22203a207b5c6e2020202020205c227469746c655c22203a205c22526573756c745c222c5c6e2020202020205c226465736372697074696f6e5c22203a205c22537472696e6720726573756c745c222c5c6e2020202020205c22747970655c22203a205c22737472696e675c225c6e202020207d5c6e20207d2c5c6e20205c2272657175697265645c22203a205b205c22726573756c745c22205d5c6e7d220a7d";

    static byte[] messageInternalAsBytes = hexStringToByteArray(messageInternalAsHexString);

    public static byte[] hexStringToByteArray(String s) {
        int len = s.length();
        byte[] data = new byte[len / 2];
        for (int i = 0; i < len; i += 2) {
            data[i / 2] = (byte) ((Character.digit(s.charAt(i), 16) << 4)
                    + Character.digit(s.charAt(i+1), 16));
        }
        return data;
    }
}

