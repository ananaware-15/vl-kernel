/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.utils.PojoSchemaUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Collections;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

/**
 * Test class for message timer utils.
 * Created on 13APR2023
 *
 * @author Alex Stucki
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Utils.class, PojoSchemaUtils.class})
public class MessageTimerUtilsTest extends MPFTestBaseHelper{

    private ModuleContext moduleContext;
    private ContextLogger contextLogger;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private static DnpContextRx context;

    @BeforeClass
    public static void beforeClass() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MessageTimerUtilsTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MessageTimerUtilsTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void before() throws Exception {
        init();
        contextLogger = UnitTestUtils.createUnitTestLogger(getClass());
        PowerMockito.mockStatic(Utils.class);
        when(Utils.createStartUpLogger(anyString(), anyString(), any(ModuleContext.class)))
                .thenReturn(contextLogger);
        when(Utils.createLogger(any(HeadersInternalRequestHeaderV2.class), anyString(), any(ModuleContext.class)))
                .thenReturn(contextLogger);

        moduleContext = mock(ModuleContext.class);
        when(moduleContext.getModuleClassLoader()).thenReturn(getClass().getClassLoader());
        mpfIntermediateMessage = new MPFIntermediateMessageV2(MPFBaseUtil.createMockTimerMessage(contextLogger,
                new HelloRequest()))
                .withUpdatedHeader(new HeadersInternalRequestHeaderV2().withContext(new HeaderContextV2()));
    }

    @Test
    public void createTimerMessageTest() {
        MessageTimerUtils.createTimerMessage(mpfIntermediateMessage.getUpdatedHeader(), "timer-1",
                FACT_MESSAGE_TYPE, new HelloRequest(), 60000L, 120000L, contextLogger)
                .test().assertNoErrors()
                .assertValue(val -> null == val.getMessageService())
                .assertValue(val -> "message-service-manager:submit-message-timer:v2".equals(val.getMessageType()))
                .assertValue(val -> "message-service-manager:timerMessagePayload:v1.json".equals(val.getPayloadSchemaName()));
    }

    @Test
    public void createTimerForReplayTest() {
        mpfIntermediateMessage.getMessage().setRetrialConfiguration(new MessageRetrialConfiguration()
                .withMaxRetryCount(2)
                .withParkBackOffInSeconds(80000));
        MessageTimerUtils.createTimerForReplay(mpfIntermediateMessage, Json.encode(new HelloRequest()).get(), DECIDER_MESSAGE_TYPE,
                        DECIDER_MESSAGE_SERVICE, "timer-1", 60000L, null, true,
                        contextLogger, 120000, TimeUnit.MICROSECONDS, new MessageOptions()
                                .withHeadersOverride(new EventClientRx.HeadersOverride().withProcessNetworkId("pnwId")))
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> null == val.getMessageService())
                .assertValue(val -> "message-service-manager:submit-message-timer:v2".equals(val.getMessageType()))
                .assertValue(val -> "message-service-manager:timerMessagePayload:v1.json".equals(val.getPayloadSchemaName()));
    }

    @Test
    public void validateAndCreateTimerMessagesTest() {
        TranslateClient translateClient = mock(TranslateClient.class);
        TLTimerMessageV2 timer = new TLTimerMessageV2()
                .withTimerName("timer-1")
                .withMessageService(DECIDER_MESSAGE_SERVICE)
                .withMessageType(DECIDER_MESSAGE_TYPE).withMsUntilExecute(60000);
        MessageTimerUtils.validateAndCreateTimerMessages(Single.just(translateClient),
                        Collections.singletonList(timer), mpfIntermediateMessage, true, contextLogger)
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> null == val.get(0).getMessageService())
                .assertValue(val -> "message-service-manager:submit-message-timer:v2".equals(val.get(0).getMessageType()))
                .assertValue(val -> "message-service-manager:timerMessagePayload:v1.json".equals(val.get(0).getPayloadSchemaName()));
    }
}
