/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.region.RegionUtils;
import com.tracelink.dnp.api.annotation.TLMPFDeciderErrorHandler;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLNotificationMessageHandler;
import com.tracelink.dnp.api.handlers.messages.rx.TLActivityMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLNotificationMessageHandlerRx;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLMessageHandlerRxV2;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.ActionFetchMessageTopicMessageTopicTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroup;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.metadatamanager.getmodelobjecttreeresponsev3.MetadataManagerGetModelObjectTreeResponseV3;
import com.tracelink.dnp.pojos.metadatamanager.getmodelobjecttreev3.MetadataManagerGetModelObjectTreeV3;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.Data;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.LocalizedValueTypeDefinition;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.polyglot.CachedFileSystem;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.appregister.MessageScanRecord;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFPartitionGroupInfoRetriever;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.translate.TranslateClientImpl;
import com.tracelink.dnp.sdk.featureflags.FeatureFlagClientProviderImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils;
import com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.VertxHelper;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.common.util.AwsUtils;
import com.tracelink.wvcache.utils.RedisWrapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.reflect.Whitebox;
import software.amazon.awssdk.regions.Region;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.MPF_CONSUMER_HEALTH_CHECK_FAILURE_COUNT;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.APP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_AWS_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_TL_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.EXPECTED_ERROR_MESSAGE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_TEST_TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_TEST_TOPIC2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_S3_THROTTLING_ERROR_COUNTER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TRANSACTION_WORKFLOW_MESSAGE_SERVICE;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@SuppressWarnings("rawtypes")
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({
        BackendRegistries.class, MPFConfigRetriever.class, RedisClientHolder.class,
        KafkaProducer.class, MPFMessagePipelineManagerRegistry.class, DefaultMetricRegistry.class,
        DnpContextBuilder.class, MPFKafkaProducer.class, FeatureToggleClient.class, DnpContextRx.class,
        TLRedisClientRegistry.class, RequestMessageUtils.class, AwsUtils.class, NotificationMessageUtils.class,
        MultiRegionMessageUtils.class, MPFPayloadScanner.class, MPFRedisClient.class
})
public class MPFTestBaseHelper {
    protected static Vertx VERTX;
    public static final String MOCK_WORLDVIEW_DOCUMENT_OBJECT_MESSAGE_SERVICE = "qe:qe-document-object-service";
    protected static ModuleContext moduleContext = ModuleContext.builder()
            .withApplicationId(uuid())
            .withManifestId(uuid())
            .withAppName(APP_NAME)
            .withModuleName("MPFTestBaseHelper").build();
    protected RedisClient redisClient;
    protected static RegionUtils regionUtils;
    protected static PrefixLookupManager prefixLookupManager;
    protected static MPFContextReqsCarrier contextReqs;
    protected static MPFConfigRetriever mpfConfigRetriever;
    protected static MPFMessagePipelineManagerRegistry msgPipelineManagerRegistry;
    protected static MPFKafkaProducer mpfKafkaProducer;
    protected static ApplicationCoordinator applicationCoordinator;
    private static final String DETAILED_KEY_1 = "incident.welcomeMessage";
    private static final String DETAILED_KEY_2 = "incident.farewellMessage";
    private static final String DATASPACE = "default";
    public static final String MOCK_TRANSACTION_SERVICE_FQN = "[mockedMessageServiceFQN]";
    private static final Boolean ignoreSolutionIdLookupException = true;

    private static final String MPF_DECIDER_ERROR_MESSAGE_TYPE_VERSIONED = MPF_DECIDER_ERROR_MESSAGE_TYPE + ":v1";

    @BeforeClass
    public static void beforeAll() {
        VERTX = VertxHelper.getVertx();
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(MPFTestBaseHelper.class);
        FeatureFlagClientProviderImpl.initialize(logger).blockingAwait();
    }

    @AfterClass
    public static void afterAll() {
        VertxHelper.close();
    }

    @Before
    public void init() {
        initRedisMocks();
        initMetricsMocks();
        try {
            initMocks();
        } catch (Exception exception) {
            System.out.println("Failed to init mocks due to: " + exception.getMessage());
            exception.printStackTrace();
        }
    }

    protected void initTranslationMocksV2(MPFIntermediateMessageV2 messageInternal, TLContext context, ContextLogger logger) {
        redisClient = PowerMockito.mock(RedisClient.class);
        RedisWrapper tlRedisClient = PowerMockito.mock(RedisWrapper.class);
        Mockito.doReturn(Single.just(tlRedisClient))
                .when(redisClient).init();
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2
                .LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue("hello apt")
                .withLanguage("en-US");
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2
                .LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue("Hallo apt")
                .withLanguage("de");
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2
                .LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue("bye apt")
                .withLanguage("en-US");
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv4 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2
                .LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue("Tschüss apt")
                .withLanguage("de");
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1,
                localizedValueTypeDefinitionv2);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv3,
                localizedValueTypeDefinitionv4);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage("en-US").withLocalizedValues(localizedValueTypeDefinitionsv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data2 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage("en-US").withLocalizedValues(localizedValueTypeDefinitionsv2);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(DETAILED_KEY_1, Json.encode(data1),
                        DETAILED_KEY_2, Json.encode(data2)));
        Mockito.doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        HeadersInternalRequestHeaderV2 headers = messageInternal.getUpdatedHeader();
        headers.setLocalizationCode("en-US");
        if (context instanceof DnpContextRx) {
            EventClientRx events = PowerMockito.mock(EventClientRx.class);
            TranslateClient translateClient = new TranslateClientImpl(redisClient,
                    "xyz"
                    ,DATASPACE
                    , ignoreSolutionIdLookupException, logger
                    , events ,"en_US","en-US");
            Mockito.when(((DnpContextRx)context).translate()).thenReturn(translateClient);
        } else if (context instanceof DnpContext) {
            EventClient events = PowerMockito.mock(EventClient.class);
            TranslateClient translateClient = new TranslateClientImpl(redisClient,
                    "xyz"
                    ,DATASPACE
                    ,ignoreSolutionIdLookupException
                    , logger
                    , events ,"en_US","en-US");
            Mockito.when(((DnpContext)context).translate()).thenReturn(translateClient);
        } else {
            EventClientRx events = PowerMockito.mock(EventClientRx.class);
            TranslateClient translateClient = new TranslateClientImpl(redisClient,
                    "xyz"
                    ,DATASPACE
                    , ignoreSolutionIdLookupException, logger
                    , events,"en_US","en-US");
            DnpContextRx mockContext = Mockito.mock(DnpContextRx.class);
            Mockito.when(mockContext.translate()).thenReturn(translateClient);
            Mockito.when(((DnpContextJs)context).contextRx()).thenReturn(mockContext);
        }
    }

    protected void initTranslationMocks(Message message, TLContext context, ContextLogger logger) {
        initTranslationMocks(context, logger, message.getContext().getHeaders());
    }

    protected void initTranslationMocks(TLContext context, ContextLogger logger, HeadersInternalRequestHeaderV2 headers) {
        redisClient = PowerMockito.mock(RedisClient.class);
        RedisWrapper tlRedisClient = PowerMockito.mock(RedisWrapper.class);
        Mockito.doReturn(Single.just(tlRedisClient))
                .when(redisClient).init();


        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("hello apt")
                .withLanguage("en-US")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Hallo apt")
                .withLanguage("de")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("bye apt")
                .withLanguage("en-US")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv4 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Tschüss apt")
                .withLanguage("de")
                .withIsRef(false);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1,
                localizedValueTypeDefinitionv2);


        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv3,
                localizedValueTypeDefinitionv4);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Data data2 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv2);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(DETAILED_KEY_1, Json.encode(data1),
                        DETAILED_KEY_2, Json.encode(data2)));

        Mockito.doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        Mockito.doReturn(Single.just("nil")).when(redisClient).rxGetKey(anyString(), any(ContextLogger.class));
        Mockito.doReturn(Single.just("OK")).when(redisClient).setKeyWithExpiry(anyString(), anyLong(), anyString(), any(ContextLogger.class));

        headers.setLocalizationCode("en-US");
        if (context instanceof DnpContextRx) {
            EventClientRx events = PowerMockito.mock(EventClientRx.class);
            TranslateClient translateClient = new TranslateClientImpl(redisClient,
                    "xyz"
                    ,DATASPACE
                    , ignoreSolutionIdLookupException, logger
                    ,events ,"en_US","en-US");
            Mockito.when(((DnpContextRx)context).translate()).thenReturn(translateClient);
        } else if(context instanceof DnpContext) {
            EventClient events = PowerMockito.mock(EventClient.class);
            TranslateClient translateClient = new TranslateClientImpl(redisClient,
                    "xyz"
                    , DATASPACE
                    , ignoreSolutionIdLookupException, logger
                    ,events ,"en_US","en-US");
            Mockito.when(((DnpContext)context).translate()).thenReturn(translateClient);
        } else {
            EventClientRx events = PowerMockito.mock(EventClientRx.class);
            TranslateClient translateClient = new TranslateClientImpl(redisClient,
                    "xyz"
                    ,DATASPACE
                    , ignoreSolutionIdLookupException, logger
                    , events,"en_US","en-US");
            DnpContextRx mockContext = Mockito.mock(DnpContextRx.class);
            Mockito.when(mockContext.translate()).thenReturn(translateClient);
            Mockito.when(((DnpContextJs)context).contextRx()).thenReturn(mockContext);
        }
    }

    static void initMocks() throws Exception {
        initMocks(true);
    }

    public static void initMocks(boolean useProducerMock) throws Exception {
        initRegionUtilsMock();
        mpfConfigRetriever = mock(MPFConfigRetriever.class);
        when(mpfConfigRetriever.getConfigForAppMessageInfo(anyString()))
                .thenReturn(Maybe.just(MPFBaseUtil.getMockAppMessageInfo()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageType()));
        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE_NO_MESSAGE_CLASS))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageTypeNoMessageClass()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE_PRESIGNED_URL))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageType()
                        .withPayloadSchemaName(MPFBaseUtil.PRESIGNED_URL_PAYLOAD_SCHEMA_NAME)));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getActivityMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE_NO_MESSAGE_CLASS))
                .thenReturn(Single.just(MPFBaseUtil.getActivityMessageTypeNoMessageClass()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE_BYPASS_S3))
                .thenReturn(Single.just(MPFBaseUtil.getActivityMessageType().withBypassS3(true)));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderResponseMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE_NO_MESSAGE_CLASS))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderResponseMessageTypeNoMessageClass()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE_BYPASS_S3))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderResponseMessageType().withBypassS3(true)));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getActivityResponseMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE_NO_MESSAGE_CLASS))
                .thenReturn(Single.just(MPFBaseUtil.getActivityResponseMessageTypeNoMessageClass()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE_BYPASS_S3))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageType().withBypassS3(true)));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE_NO_MESSAGE_CLASS))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageTypeNoMessageClass()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE_PRESIGNED_URL))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageType()
                        .withPayloadSchemaName(MPFBaseUtil.PRESIGNED_URL_PAYLOAD_SCHEMA_NAME)));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.FACT_V1_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getFactV1MessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getTimerMessageTypeV1()));

        when(mpfConfigRetriever.getConfigForMessageType(MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getTimerMessageTypeV6()));

        when(mpfConfigRetriever.getConfigForMessageType(MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V5_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getTimerMessageTypeV5()));

        when(mpfConfigRetriever.getConfigForMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .thenReturn(Single.error(new MPFBadRequestException("The config for Message Type does not exist")));

        when(mpfConfigRetriever.getConfigForMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE_VERSIONED))
                .thenReturn(Single.just(MPFBaseUtil.getErrorDeciderMessageType()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE_ONE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageServiceOne()));

        when(mpfConfigRetriever.getConfigForMessageService(TRANSACTION_WORKFLOW_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getTransactionWorkflowMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(MOCK_WORLDVIEW_DOCUMENT_OBJECT_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getWorldviewDocumentObjectMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(MOCK_TRANSACTION_SERVICE_FQN))
                .thenReturn(Single.just(MPFBaseUtil.getMockTransactionWorkflowMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getActivityMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getOutboundRequestMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.FACT_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageService()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFErrorHandlingUtil.getMPFDeciderErrorMessageTypeFQN()))
                .thenReturn(Single.just(MPFBaseUtil.getErrorDeciderMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFErrorHandlingUtil.INDEX_DLQ_MESSAGE_TYPE_V_1))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFErrorHandlingUtil.MPF_FACT_ERROR_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(GlobalConstants.FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getOutboundFactMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getOutboundRequestMessageType()));
        when(mpfConfigRetriever.useNewS3Prefix()).thenReturn(true);
        when(mpfConfigRetriever.useMessageState()).thenReturn(true);
        when(mpfConfigRetriever.useServiceIdInTimers()).thenReturn(true);

        when(mpfConfigRetriever.getConfigForMessageType(GlobalConstants.TIMER_MESSAGE_TYPE_V6))
                .thenReturn(Single.just(MPFBaseUtil.getTimerMessageTypeV6()));

        ActionFetchMessageTopicMessageTopicTypeDef mpfTestTopicTypeDef = new ActionFetchMessageTopicMessageTopicTypeDef();
        mpfTestTopicTypeDef.setNumberPartitions(3);
        mpfTestTopicTypeDef.setMessageTopicFqn(MPF_TEST_TOPIC);

        when(mpfConfigRetriever.getConfigForMessageTopic(MPF_TEST_TOPIC))
                .thenReturn(Single.just(mpfTestTopicTypeDef));

        mpfTestTopicTypeDef.setMessageTopicFqn(MPF_TEST_TOPIC2);
        when(mpfConfigRetriever.getConfigForMessageTopic(MPF_TEST_TOPIC2))
                .thenReturn(Single.just(mpfTestTopicTypeDef));

        when(mpfConfigRetriever.getConfigForTransactionWorkflowMessageServices(any()))
                .thenReturn(Single.just(MOCK_TRANSACTION_SERVICE_FQN));

        when(mpfConfigRetriever.getKafkaBootstrapServerAddress()).thenReturn(Single.just("localhost"));
        mockStatic(MPFConfigRetriever.class);
        when(MPFConfigRetriever.getInstance()).thenReturn(mpfConfigRetriever);

        MPFPayloadScanner mpfPayloadScanner = Mockito.mock(MPFPayloadScanner.class);
        Mockito.when(mpfPayloadScanner.getPreSignedUrlFields(any(), anyString()))
                .thenReturn(Single.just(Collections.emptyList()));
        mockStatic(MPFPayloadScanner.class);
        Mockito.when(MPFPayloadScanner.getInstance()).thenReturn(mpfPayloadScanner);

        KafkaProducer kafkaProducer = mock(KafkaProducer.class);
        mockStatic(KafkaProducer.class);
        when(KafkaProducer.create(any(Vertx.class), anyMap())).thenReturn(kafkaProducer);

        TLMessagePipelineManager messagePipelineManager = mock(TLMessagePipelineManager.class);
        when(messagePipelineManager.start(any(MPFContextReqsCarrier.class), anyString())).thenReturn(Completable.complete());
        TLMessagePipeline messagePipeline = mock(TLMessagePipeline.class);
        when(messagePipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMaxMessageProcessingTimeInMins(1));
        when(messagePipelineManager.getMessagePipelines()).thenReturn(Collections.singletonList(messagePipeline));

        mockStatic(MPFMessagePipelineManagerRegistry.class);
        msgPipelineManagerRegistry = mock(MPFMessagePipelineManagerRegistry.class);
        when(MPFMessagePipelineManagerRegistry.getInstance()).thenReturn(msgPipelineManagerRegistry);
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(true);
        when(msgPipelineManagerRegistry.getTlMessagePipelineManager(anyString())).thenReturn(messagePipelineManager);
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(2000000000L);

        prefixLookupManager = mock(PrefixLookupManager.class);
        when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), any(MPFMessageClass.class), anyBoolean())).thenReturn(
                Single.just(Pair.of("prefix", "ownerId")));
        Mockito.when(prefixLookupManager.getErrorMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), anyString(), anyBoolean())).thenReturn(Single.just(Pair.of("prefix", "ownerId")));

        var logger = UnitTestUtils.createUnitTestLogger(MPFTestBaseHelper.class);
        applicationCoordinator = ApplicationCoordinator.builder()
                .withVertx(mock(Vertx.class))
                .withMessenger(new VerticleMessenger(VERTX, moduleContext, logger))
                .withMetricRegistry(new MetricRegistry(moduleContext))
                .withModuleInfo(moduleContext)
                .withFileSystem(mock(CachedFileSystem.class))
                .withLogger(logger)
                .build()
                .get();

        contextReqs = new MPFContextReqsCarrier(TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER, prefixLookupManager,
                mock(PolicyVerifier.class), applicationCoordinator);

        if (useProducerMock) {
            mockStatic(MPFKafkaProducer.class);
            mpfKafkaProducer = mock(MPFKafkaProducer.class);

            Mockito.when(MPFKafkaProducer.getInstance()).thenReturn(mpfKafkaProducer);
            Mockito.when(mpfKafkaProducer.createKafkaProducer()).thenReturn(Completable.complete());
            Mockito.when(mpfKafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                    .thenReturn(Completable.complete());
            PowerMockito.when(mpfKafkaProducer, "publishKafkaMessage", any(KafkaOutboundMessageWrapper.class))
                    .thenCallRealMethod();
            PowerMockito.doNothing().when(MPFKafkaProducer.class, "init", any(Vertx.class), any(ModuleContext.class));
        }

        Whitebox.setInternalState(mpfConfigRetriever, "initialized", true);
        Whitebox.setInternalState(messagePipelineManager, "started", true);

        mockStatic(FeatureToggleClient.class);
        // Must be overridden to use MPF V1
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(true);
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContext.class))).thenReturn(true);
        ActionFetchMessageTopicMessageTopicTypeDef topicTypeDef = new ActionFetchMessageTopicMessageTopicTypeDef();
        List<PartitionGroup> pgs = new ArrayList<>();
        PartitionGroup myPg = new PartitionGroup().withName("myPg");
        pgs.add(myPg);
        topicTypeDef.setPartitionGroups(pgs);
        topicTypeDef.setNumberPartitions(10);

        RedisClient redisClient = RedisClientHolder.getInstance();
        Mockito.when(redisClient.rxGetHashFieldValue(eq("MESSAGE_TOPICS_TABLE"), anyString()))
                .thenReturn(Single.just(Json.encode(topicTypeDef)));
        MPFPartitionGroupInfoRetriever.getInstance().init(VERTX);
        MPFRedisClient mpfRedisClient = mock(MPFRedisClient.class);
        mockStatic(MPFRedisClient.class);
        when(MPFRedisClient.getInstance()).thenReturn(mpfRedisClient);
    }

    /**
     * Init the mock response when MPFPayload scanner needs to call to SMDM.
     *
     * @param pathToFile Path to resource file with JSON response object
     * @param eventClient Mocked Rx event client
     */
    public static void initGetModelObjectTreeMock(String pathToFile, EventClientRx eventClient) {
        Path filePath = Path.of(pathToFile);
        try {
            String jsonStr = Files.readString(filePath);
            MetadataManagerGetModelObjectTreeResponseV3 getModelObjectTreeResponseV1 =
                    io.vertx.core.json.Json.decodeValue(jsonStr, MetadataManagerGetModelObjectTreeResponseV3.class);
            Mockito.when(eventClient.send(anyString(), anyString(), any(MetadataManagerGetModelObjectTreeV3.class),
                    any(Class.class))).thenReturn(Single.just(getModelObjectTreeResponseV1));
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Init the mock response when MPFPayload scanner needs to call to SMDM.
     *
     * @param pathToFile Path to resource file with JSON response object
     * @param eventClient Mocked NON Rx event client
     */
    public static void initGetModelObjectTreeMock(String pathToFile, EventClient eventClient) {
        Path filePath = Path.of(pathToFile);
        try {
            String jsonStr = Files.readString(filePath);
            MetadataManagerGetModelObjectTreeResponseV3 getModelObjectTreeResponseV1 =
                    io.vertx.core.json.Json.decodeValue(jsonStr, MetadataManagerGetModelObjectTreeResponseV3.class);
            Mockito.when(eventClient.send(anyString(), anyString(), any(MetadataManagerGetModelObjectTreeV3.class),
                    any(Class.class))).thenReturn(Try.success(getModelObjectTreeResponseV1));
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Init the mocks for RegionUtils to get current and available TL regions
     * @throws Exception If error when mocking new RegionUtils
     */
    private static void initRegionUtilsMock() throws Exception {
        TLRedisClientProvider redisClientProvider = PowerMockito.mock(TLRedisClientProvider.class);
        when(redisClientProvider.getClient()).thenReturn(Single.just(mock(TLRedisClient.class)));

        PowerMockito.mockStatic(TLRedisClientRegistry.class);
        when(TLRedisClientRegistry.getProvider()).thenReturn(redisClientProvider);

        regionUtils = mock(RegionUtils.class);
        when(regionUtils.getTlRegions()).thenReturn(Single.just(List.of(OTHER_REGION, CURRENT_TL_REGION)));
        when(regionUtils.getTlRegion(CURRENT_AWS_REGION)).thenReturn(Single.just(CURRENT_TL_REGION));
        whenNew(RegionUtils.class).withAnyArguments().thenReturn(regionUtils);

        mockStatic(AwsUtils.class);
        when(AwsUtils.loadRegion()).thenReturn(Region.US_EAST_1);
    }

    public static void mockUnavailableRegionUtils() {
        Mockito.when(regionUtils.getTlRegion(anyString()))
                .thenReturn(Single.error(new RuntimeException(EXPECTED_ERROR_MESSAGE)));
        Mockito.when(regionUtils.getTlRegions()).thenReturn(Single.error(new RuntimeException(EXPECTED_ERROR_MESSAGE)));
    }

    public static void initRedisMocks() {
        var redisClient = PowerMockito.mock(RedisClient.class);
        var tlRedisClient = PowerMockito.mock(TLRedisClient.class);
        doReturn(Single.just(tlRedisClient)).when(redisClient).init();

        PowerMockito.mockStatic(RedisClientHolder.class);
        PowerMockito.when(RedisClientHolder.getInstance()).thenReturn(redisClient);
        PowerMockito.when(RedisClientHolder.getInstance(anyString(), anyInt())).thenReturn(redisClient);
    }

    public static void initMetricsMocks() {
        MetricTestUtils.setupRegistry();
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        MetricTestUtils.setupCounter(metricRegistry, Counter.class, "message.success");
        MetricTestUtils.setupCounter(metricRegistry, Counter.class, "message.fail");
        MetricTestUtils.setupCounter(metricRegistry, Counter.class, "message.skip");
        MetricTestUtils.setupCounter(metricRegistry, Counter.class, "presignedurl.cache.removals");
        MetricTestUtils.setupCounter(metricRegistry, Counter.class, "appmsginfo.retrieval.failures");
        MetricTestUtils.setupCounter(metricRegistry, Counter.class, MPF_CONSUMER_HEALTH_CHECK_FAILURE_COUNT);
        MetricTestUtils.setupCounter(metricRegistry, Counter.class, MESSAGE_S3_THROTTLING_ERROR_COUNTER);
        MetricTestUtils.setupTimer(metricRegistry, Timer.class.getName(),"timer");
        MetricTestUtils.setupTimer(metricRegistry, Timer.class.getName(),"message.process.latency");
        MetricTestUtils.setupTimer(metricRegistry, Timer.class.getName(),"kafka.offset.request.latency");
        MetricTestUtils.setupDistributionSummary(metricRegistry, DistributionSummary.class, "summary");
    }

    public static void mockTlMessagePipelineManagerStart() {
        final TLMessagePipelineManager tlMessagePipelineManager = Mockito.mock(TLMessagePipelineManager.class);
        Mockito.when(tlMessagePipelineManager.start(any(MPFContextReqsCarrier.class), anyString()))
                .thenReturn(Completable.complete());
    }

    public void initTLBuilderMock(TLContext context, MPFIntermediateMessageV2 mpfIntermediateMessage) {
        mpfIntermediateMessage.setContext(context);
        mpfIntermediateMessage.setContextReqs(contextReqs);

        setContextBuilderMocks(context);
    }

    private void setContextBuilderMocks(TLContext context) {
        DnpContextBuilder dnpContextBuilder = PowerMockito.mock(DnpContextBuilder.class);
        PowerMockito.mockStatic(DnpContextBuilder.class);
        PowerMockito.when(DnpContextBuilder.ofType(any(DnpContextBuilder.BuilderType.class)))
                .thenReturn(dnpContextBuilder);
        PowerMockito.when(dnpContextBuilder.withConfig(any())).thenReturn(dnpContextBuilder);
        PowerMockito.when(dnpContextBuilder.withHeader(any())).thenReturn(dnpContextBuilder);
        PowerMockito.when(dnpContextBuilder.withLogger(any())).thenReturn(dnpContextBuilder);
        PowerMockito.when(dnpContextBuilder.withModuleContext(any())).thenReturn(dnpContextBuilder);
        PowerMockito.when(dnpContextBuilder.withVertx(any())).thenReturn(dnpContextBuilder);
        PowerMockito.when(dnpContextBuilder.withVaultKeyLoader(any())).thenReturn(dnpContextBuilder);
        PowerMockito.when(dnpContextBuilder.withMemcachedClientDelegateMap(any())).thenReturn(dnpContextBuilder);
        PowerMockito.when(dnpContextBuilder.withMpfContext(any())).thenReturn(dnpContextBuilder);
        PowerMockito.when(dnpContextBuilder.withPolicyVerifier(any())).thenReturn(dnpContextBuilder);
        PowerMockito.when(dnpContextBuilder.withPrefixLookupManager(any())).thenReturn(dnpContextBuilder);
        PowerMockito.when(dnpContextBuilder.withApplicationCoordinator(any())).thenReturn(dnpContextBuilder);
        PowerMockito.when(dnpContextBuilder.withHandlerDisableLinking(anyBoolean())).thenReturn(dnpContextBuilder);
        PowerMockito.when(dnpContextBuilder.withMessage(any())).thenReturn(dnpContextBuilder);
        PowerMockito.when(dnpContextBuilder.build()).thenReturn(Maybe.just(context));
    }

    public static MessageScanRecord createScanRecord(TLDeciderMessageHandler handler) {
        TLMessageHandler tlMessageHandler = handler.getClass().getAnnotation(TLMessageHandler.class);
        return createScanRecord(tlMessageHandler);
    }

    public static MessageScanRecord createScanRecord(TLDeciderMessageHandlerRx handler) {
        TLMessageHandler tlMessageHandler = handler.getClass().getAnnotation(TLMessageHandler.class);
        return createScanRecord(tlMessageHandler);
    }

    public static MessageScanRecord createScanRecord(TLActivityMessageHandler handler) {
        TLMessageHandler tlMessageHandler = handler.getClass().getAnnotation(TLMessageHandler.class);
        return createScanRecord(tlMessageHandler);
    }

    public static MessageScanRecord createScanRecord(TLActivityMessageHandlerRx handler) {
        TLMessageHandler tlMessageHandler = handler.getClass().getAnnotation(TLMessageHandler.class);
        return createScanRecord(tlMessageHandler);
    }

    public static MessageScanRecord createScanRecord(TLNotificationMessageHandler handler) {
        TLMessageHandler tlMessageHandler = handler.getClass().getAnnotation(TLMessageHandler.class);
        return createScanRecord(tlMessageHandler);
    }

    public static MessageScanRecord createScanRecord(TLNotificationMessageHandlerRx handler) {
        TLMessageHandler tlMessageHandler = handler.getClass().getAnnotation(TLMessageHandler.class);
        return createScanRecord(tlMessageHandler);
    }

    public static MessageScanRecord createScanRecord(TLMessageHandlerRxV2 handler) {
        TLMessageHandler tlMessageHandler = handler.getClass().getAnnotation(TLMessageHandler.class);
        return createScanRecord(tlMessageHandler);
    }

    public static MessageScanRecord createScanRecord(TLErrorMessageHandlerRxV2 handler) {
        TLMPFDeciderErrorHandler tlMessageHandler = handler.getClass().getAnnotation(TLMPFDeciderErrorHandler.class);
        return createScanRecord(tlMessageHandler);
    }

    public static MessageScanRecord createScanRecord(TLMessageHandler tlMessageHandler) {
        MessageScanRecord record;
        if (Objects.nonNull(tlMessageHandler)) {
            MessageHandler messageHandler = PowerMockito.mock(MessageHandler.class);
            PowerMockito.when(messageHandler.getMessageType()).thenReturn(tlMessageHandler.messageType());
            PowerMockito.when(messageHandler.getMessageService()).thenReturn(tlMessageHandler.messageService());
            PowerMockito.when(messageHandler.isDisableTranslation()).thenReturn(tlMessageHandler.disableTranslation());
            PowerMockito.when(messageHandler.getEnforcementPoints()).thenReturn(tlMessageHandler.enforcementPoints());

            record = PowerMockito.mock(MessageScanRecord.class);
            PowerMockito.when(record.getHandlerInfo()).thenReturn(messageHandler);
        } else {
            record = null;
        }
        return record;
    }

    public static MessageScanRecord createScanRecord(TLMPFDeciderErrorHandler tlMessageHandler) {
        MessageScanRecord record;
        if (Objects.nonNull(tlMessageHandler)) {
            MessageHandler messageHandler = PowerMockito.mock(MessageHandler.class);
            PowerMockito.when(messageHandler.getMessageType()).thenReturn(MPF_DECIDER_ERROR_MESSAGE_TYPE);
            PowerMockito.when(messageHandler.getMessageService()).thenReturn(tlMessageHandler.messageService());
            PowerMockito.when(messageHandler.isDisableTranslation()).thenReturn(tlMessageHandler.disableTranslation());
            PowerMockito.when(messageHandler.getEnforcementPoints()).thenReturn(tlMessageHandler.enforcementPoints());

            record = PowerMockito.mock(MessageScanRecord.class);
            PowerMockito.when(record.getHandlerInfo()).thenReturn(messageHandler);
        } else {
            record = null;
        }
        return record;
    }

    @After
    public void clean() {

    }
}
