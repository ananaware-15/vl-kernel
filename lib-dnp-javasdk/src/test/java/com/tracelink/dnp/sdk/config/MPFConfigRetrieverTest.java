/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */
package com.tracelink.dnp.sdk.config;

import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoAppMessageInfoTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.ActionFetchMessageServiceMessageServiceTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev5.ActionFetchMessageTypeMessageTypeTypeDef;
import com.tracelink.dnp.sdk.TLLauncher;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.testutils.reflect.Whitebox;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.kafka.client.util.TLSystemUtils;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.reactivex.schedulers.TestScheduler;
import io.vertx.core.Handler;
import io.vertx.reactivex.core.Vertx;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.config.MPFConfigRetriever.APP_MESSAGE_INFO_TABLE;
import static com.tracelink.dnp.sdk.config.MPFConfigRetriever.BOOTSTRAP_SERVER_ADDRESS;
import static com.tracelink.dnp.sdk.config.MPFConfigRetriever.KAFKA_INFO;
import static com.tracelink.dnp.sdk.config.MPFConfigRetriever.MESSAGE_SERVICE_CONFIG_TABLE;
import static com.tracelink.dnp.sdk.config.MPFConfigRetriever.REFRESH_FEATURE_FLAG_INTERVAL_MS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_TEST_TOPIC;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TOPICS_TABLE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TYPE_CONFIG_TABLE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_28356_REDIS_READ_WRITE_MESSAGE_STATE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_28356_REDIS_READ_WRITE_MESSAGE_STATE_DEFAULT;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_59440_MPF_REDIS_OFFSET_MANAGEMENT;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_59440_MPF_REDIS_OFFSET_MANAGEMENT_DEFAULT;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT_DEFAULT;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Schedulers.class, DefaultMetricRegistry.class, MPFRedisClient.class, MPFConfigRetriever.class,
        TLSystemUtils.class, EnvironmentUtils.class, FeatureToggleClient.class, TLLauncher.class, FeatureToggleClient.class})
public class MPFConfigRetrieverTest {

    private static MPFConfigRetriever mpfConfigRetriever;
    private static MPFRedisClient redisClient;
    private static Vertx vertx;
    private DnpContextRx context;
    private final TestScheduler testIoScheduler = new TestScheduler();
    private static int vertxSetTimerCount = 0;
    private static final ArgumentCaptor<Handler> timerHandlerCaptor = ArgumentCaptor.forClass(Handler.class);


    @BeforeClass
    public static void beforeClass() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + MPFConfigRetrieverTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        MPFTestBaseHelper.initMetricsMocks();

        redisClient = mock(MPFRedisClient.class);
        vertx = mock(Vertx.class);
        mpfConfigRetriever = MPFConfigRetriever.getInstance();
        mpfConfigRetriever.init(vertx);
    }

    @AfterClass
    public static void afterClass() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + MPFConfigRetrieverTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        RxJavaPlugins.reset();
        mockStatic(MPFRedisClient.class);
        when(MPFRedisClient.getInstance()).thenReturn(redisClient);

        context = mock(DnpContextRx.class);
        mpfConfigRetriever.setTlContext(null);

        mockStatic(FeatureToggleClient.class);
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class)))
                .thenAnswer(inv -> inv.getArguments()[1]);

        mockStatic(TLSystemUtils.class);
        when(TLSystemUtils.getSystemEnvKafkaClusterName())
                .thenReturn(TLSystemUtils.LOCALHOST)
                .thenReturn("clustername");

        mockStatic(EnvironmentUtils.class);
        when(EnvironmentUtils.getDefaultAppConfigExceptionRetryInitialDelayMs()).thenReturn(200L);
        when(EnvironmentUtils.getDefaultAppConfigExceptionRetryCount()).thenReturn(2L);

        mockStatic(TLLauncher.class);
        when(TLLauncher.isShutdownInProgress()).thenReturn(false);

        mockStatic(FeatureToggleClient.class);
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
    }

    @Test
    public void getConfigForMessageTypeTest() {
        ActionFetchMessageTypeMessageTypeTypeDef messageType = MPFBaseUtil.getFactMessageType();
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_TYPE_CONFIG_TABLE), eq(FACT_MESSAGE_TYPE)))
                .thenReturn(Single.just(Json.encode(messageType).get()));
        mpfConfigRetriever.getConfigForMessageType(FACT_MESSAGE_TYPE)
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> messageType.getMessageTypeFqn().equals(val.getMessageTypeFqn()));

        mpfConfigRetriever.getConfigForMessageType(FACT_MESSAGE_TYPE)
                .test().awaitCount(1).assertNoErrors();

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_TYPE_CONFIG_TABLE), eq(FACT_MESSAGE_TYPE));
    }

    @Test
    public void getConfigForMessageTypeNotFoundTest() {
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_TYPE_CONFIG_TABLE), eq(DECIDER_MESSAGE_TYPE)))
                .thenReturn(Single.error(new KeyNotFoundException()));
        mpfConfigRetriever.getConfigForMessageType(DECIDER_MESSAGE_TYPE)
                .test().awaitCount(1).assertError(MPFBadRequestException.class);
        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_TYPE_CONFIG_TABLE), eq(DECIDER_MESSAGE_TYPE));
    }

    @Test
    public void getConfigForMessageTypeExceptionTest() {
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_TYPE_CONFIG_TABLE), eq(ACTIVITY_MESSAGE_TYPE)))
                .thenReturn(Single.error(new ServiceTemporaryUnavailableException("Temporarily Unavailable")));
        mpfConfigRetriever.getConfigForMessageType(ACTIVITY_MESSAGE_TYPE)
                .test().awaitCount(1).assertError(ServiceTemporaryUnavailableException.class);
        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_TYPE_CONFIG_TABLE), eq(ACTIVITY_MESSAGE_TYPE));
    }

    @Test
    public void getConfigForMessageServiceTest() {
        ActionFetchMessageServiceMessageServiceTypeDef messageService = MPFBaseUtil.getFactMessageService();
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_SERVICE_CONFIG_TABLE), eq(FACT_MESSAGE_SERVICE)))
                .thenReturn(Single.just(Json.encode(messageService).get()));
        mpfConfigRetriever.getConfigForMessageService(FACT_MESSAGE_SERVICE)
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> messageService.getMessageServiceFqn().equals(val.getMessageServiceFqn()));

        mpfConfigRetriever.getConfigForMessageService(FACT_MESSAGE_SERVICE)
                .test().awaitCount(1).assertNoErrors();

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_SERVICE_CONFIG_TABLE), eq(FACT_MESSAGE_SERVICE));
    }

    @Test
    public void getConfigForMessageServiceNotFoundTest() {
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_SERVICE_CONFIG_TABLE), eq(DECIDER_MESSAGE_SERVICE)))
                .thenReturn(Single.error(new KeyNotFoundException()));
        mpfConfigRetriever.getConfigForMessageService(DECIDER_MESSAGE_SERVICE)
                .test().awaitCount(1)
                .assertError(MPFBadRequestException.class);

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_SERVICE_CONFIG_TABLE), eq(DECIDER_MESSAGE_SERVICE));
    }

    @Test
    public void getConfigForMessageServiceExceptionTest() {
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_SERVICE_CONFIG_TABLE), eq(ACTIVITY_MESSAGE_SERVICE)))
                .thenReturn(Single.error(new ServiceTemporaryUnavailableException("Temporarily Unavailable")));
        mpfConfigRetriever.getConfigForMessageService(ACTIVITY_MESSAGE_SERVICE)
                .test().awaitCount(1)
                .assertError(ServiceTemporaryUnavailableException.class);

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_SERVICE_CONFIG_TABLE), eq(ACTIVITY_MESSAGE_SERVICE));
    }

    @Test
    public void getConfigForMessageTopicExceptionTest() {
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_TOPICS_TABLE), eq(MPF_TEST_TOPIC)))
                .thenReturn(Single.error(new ServiceTemporaryUnavailableException("Temporarily Unavailable")));
        mpfConfigRetriever.getConfigForMessageTopic(MPF_TEST_TOPIC)
                .test().awaitCount(1)
                .assertError(ServiceTemporaryUnavailableException.class);

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_TOPICS_TABLE), eq(MPF_TEST_TOPIC));
    }

    @Test
    public void getConfigForAppMessageInfoTest() {
        ActionFetchAppMessageInfoAppMessageInfoTypeDef appMessageInfo = MPFBaseUtil.getMockAppMessageInfo();
        appMessageInfo.setApplicationName(appMessageInfo.getApplicationName() + "-1");
        when(redisClient.rxGetHashFieldValue(eq(APP_MESSAGE_INFO_TABLE), eq(appMessageInfo.getApplicationName())))
                .thenReturn(Single.just(Json.encode(appMessageInfo).get()));
        mpfConfigRetriever.getConfigForAppMessageInfo(appMessageInfo.getApplicationName())
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> appMessageInfo.getApplicationName().equals(val.getApplicationName()));

        mpfConfigRetriever.getConfigForAppMessageInfo(appMessageInfo.getApplicationName())
                .test().awaitCount(1).assertNoErrors();

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(APP_MESSAGE_INFO_TABLE), eq(appMessageInfo.getApplicationName()));
    }

    @Test
    public void GetConfigForAppMessageInfoExceptionTestSuccessRetry() {
        ActionFetchAppMessageInfoAppMessageInfoTypeDef appMessageInfo = MPFBaseUtil.getMockAppMessageInfo();
        appMessageInfo.setApplicationName(appMessageInfo.getApplicationName() + "-3");
        when(redisClient.rxGetHashFieldValue(eq(APP_MESSAGE_INFO_TABLE), eq(appMessageInfo.getApplicationName())))
                .thenReturn(Single.error(new Exception()))
                .thenReturn(Single.just(Json.encode(appMessageInfo).get()));
        mpfConfigRetriever.getConfigForAppMessageInfo(appMessageInfo.getApplicationName())
                .test().awaitCount(1)
                .assertValue(value -> value.equals(appMessageInfo)).assertNoErrors();

        verify(redisClient, times(2))
                .rxGetHashFieldValue(eq(APP_MESSAGE_INFO_TABLE), eq(appMessageInfo.getApplicationName()));
    }

    @Test
    public void GetConfigForAppMessageInfoExceptionTestFailedRetry() {
        ContextLogger contextLogger = mock(ContextLogger.class);
        Whitebox.setInternalState(mpfConfigRetriever, "CONTEXT_LOGGER", contextLogger);
        ActionFetchAppMessageInfoAppMessageInfoTypeDef appMessageInfo = MPFBaseUtil.getMockAppMessageInfo();
        appMessageInfo.setApplicationName(appMessageInfo.getApplicationName() + "-4");
        when(redisClient.rxGetHashFieldValue(eq(APP_MESSAGE_INFO_TABLE), eq(appMessageInfo.getApplicationName())))
                .thenReturn(Single.error(new Exception()));

        mpfConfigRetriever.getConfigForAppMessageInfo(appMessageInfo.getApplicationName())
                .test().awaitCount(1).assertNoValues().assertComplete().assertNoErrors();

        verify(redisClient, times(3))
                .rxGetHashFieldValue(eq(APP_MESSAGE_INFO_TABLE), eq(appMessageInfo.getApplicationName()));
        verify(contextLogger).error(anyString(), anyString(), any(Throwable.class));
    }

    @Test
    public void getKafkaBootstrapServerAddressTest() {
        String addr = "localhost:9092";
        when(redisClient.rxGetHashFieldValue(eq(KAFKA_INFO), eq(BOOTSTRAP_SERVER_ADDRESS)))
                .thenReturn(Single.just(addr));

        mpfConfigRetriever.getKafkaBootstrapServerAddress()
                .test().awaitCount(1).assertNoErrors()
                .assertValue(TLSystemUtils.LOCALHOST);

        verify(redisClient, never())
                .rxGetHashFieldValue(eq(KAFKA_INFO), eq(BOOTSTRAP_SERVER_ADDRESS));

        mpfConfigRetriever.getKafkaBootstrapServerAddress()
                .test().awaitCount(1).assertNoErrors()
                .assertValue(addr::equals);

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(KAFKA_INFO), eq(BOOTSTRAP_SERVER_ADDRESS));
    }

    @Test
    public void revokeBeforeReassigningPartitionToSameConsumerTest() {
        RxJavaPlugins.setIoSchedulerHandler(s -> testIoScheduler);
        assertTrue(mpfConfigRetriever.revokeBeforeReassigningPartitionToSameConsumer());
        verifyStatic(FeatureToggleClient.class, never());
        FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class));

        triggerFirstFeatureFlagRefreshForTest();
        testIoScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verifyStatic(FeatureToggleClient.class, never());
        FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class));
        incrementAndVerifySetTimer(timerHandlerCaptor, 1);

        mpfConfigRetriever.setTlContext(context);

        when(FeatureToggleClient.check(eq(TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT), anyBoolean(), any(DnpContextRx.class)))
                .thenReturn(false);
        timerHandlerCaptor.getValue().handle(1234L);
        testIoScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verifyStatic(FeatureToggleClient.class);
        FeatureToggleClient.check(TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT,
                TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT_DEFAULT, context);
        assertFalse(mpfConfigRetriever.revokeBeforeReassigningPartitionToSameConsumer());
        incrementAndVerifySetTimer(timerHandlerCaptor, 1);

        when(FeatureToggleClient.check(eq(TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT), anyBoolean(), any(DnpContextRx.class)))
                .thenReturn(true);
        timerHandlerCaptor.getValue().handle(1235L);
        testIoScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verifyStatic(FeatureToggleClient.class, times(1));
        FeatureToggleClient.check(TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT,
                TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT_DEFAULT, context);
        verifyStatic(FeatureToggleClient.class, times(1));
        FeatureToggleClient.check(TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT,
                false, context);
        assertTrue(mpfConfigRetriever.revokeBeforeReassigningPartitionToSameConsumer());
        incrementAndVerifySetTimer(timerHandlerCaptor, 1);
    }

    @Test
    public void testRefreshFeatureFlags() {
        RxJavaPlugins.setIoSchedulerHandler(s -> testIoScheduler);

        triggerFirstFeatureFlagRefreshForTest();
        testIoScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verifyStatic(FeatureToggleClient.class, never());
        FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class));
        incrementAndVerifySetTimer(timerHandlerCaptor, 1);

        mpfConfigRetriever.startFeatureFlagRefreshIfNeeded();
        testIoScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verifyStatic(FeatureToggleClient.class, never());
        FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class));
        incrementAndVerifySetTimer(timerHandlerCaptor, 0);

        mpfConfigRetriever.setTlContext(context);

        timerHandlerCaptor.getValue().handle(1234L);
        testIoScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verifyStatic(FeatureToggleClient.class);
        FeatureToggleClient.check(TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT,
                TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT_DEFAULT, context);
        incrementAndVerifySetTimer(timerHandlerCaptor, 1);

        when(FeatureToggleClient.check(eq(TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT), anyBoolean(), any(DnpContextRx.class)))
                .thenThrow(new RuntimeException());

        timerHandlerCaptor.getValue().handle(1235L);
        testIoScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verifyStatic(FeatureToggleClient.class, times(2));
        FeatureToggleClient.check(TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT,
                TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT_DEFAULT, context);
        incrementAndVerifySetTimer(timerHandlerCaptor, 1);

        when(TLLauncher.isShutdownInProgress()).thenReturn(true);
        timerHandlerCaptor.getValue().handle(1236L);
        testIoScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verifyStatic(FeatureToggleClient.class, times(2));
        FeatureToggleClient.check(TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT,
                TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT_DEFAULT, context);
        incrementAndVerifySetTimer(timerHandlerCaptor, 0);
    }

    public void useMessageStateReturnsFeatureFlagValue() {
        DnpContextRx contextRx = mock(DnpContextRx.class);
        mpfConfigRetriever.setTlContext(contextRx);
        when(FeatureToggleClient.check(eq(TL_28356_REDIS_READ_WRITE_MESSAGE_STATE),
                eq(TL_28356_REDIS_READ_WRITE_MESSAGE_STATE_DEFAULT), eq(contextRx))).thenReturn(true);

        org.junit.Assert.assertTrue(mpfConfigRetriever.useMessageState());

        verifyStatic(FeatureToggleClient.class);
        FeatureToggleClient.check(eq(TL_28356_REDIS_READ_WRITE_MESSAGE_STATE),
                eq(TL_28356_REDIS_READ_WRITE_MESSAGE_STATE_DEFAULT), eq(contextRx));
    }

    @Test
    public void useRedisOffsetManagementReturnsFeatureFlagValue() {
        DnpContextRx contextRx = mock(DnpContextRx.class);
        mpfConfigRetriever.setTlContext(contextRx);
        when(FeatureToggleClient.check(eq(TL_59440_MPF_REDIS_OFFSET_MANAGEMENT),
                eq(TL_59440_MPF_REDIS_OFFSET_MANAGEMENT_DEFAULT), eq(contextRx))).thenReturn(true);

        org.junit.Assert.assertTrue(mpfConfigRetriever.useRedisOffsetManagement());

        verifyStatic(FeatureToggleClient.class);
        FeatureToggleClient.check(eq(TL_59440_MPF_REDIS_OFFSET_MANAGEMENT),
                eq(TL_59440_MPF_REDIS_OFFSET_MANAGEMENT_DEFAULT), eq(contextRx));
    }
/**
     * Trigger the first refresh of feature flags for a given test depending on whether the vertx timer was set in a previous test
     */
    private void triggerFirstFeatureFlagRefreshForTest() {
        if (timerHandlerCaptor.getAllValues().size() > 0) {
            timerHandlerCaptor.getValue().handle(1233L);
        } else {
            mpfConfigRetriever.startFeatureFlagRefreshIfNeeded();
        }
    }

    /**
     * Increment the total expected number of setTimer calls and verify setTimer has been called that many times for the refresh interval.
     *
     * @param timerHandlerCaptor Captor for the handler passed to the vertx timer.
     * @param numIncrease        Number of expected invocations to increase the total by.
     */
    private void incrementAndVerifySetTimer(ArgumentCaptor<Handler> timerHandlerCaptor, int numIncrease) {
        vertxSetTimerCount += numIncrease;
        verify(vertx, times(vertxSetTimerCount)).setTimer(eq(REFRESH_FEATURE_FLAG_INTERVAL_MS), timerHandlerCaptor.capture());
    }
}

