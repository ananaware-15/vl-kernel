/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.adapter;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLEndProcessingMessage;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.utils.parser.JsonObject;

import org.apache.commons.lang3.tuple.Pair;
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

import java.util.ArrayList;
import java.util.List;

import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.LICENSE_PLATE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_DELIMITER;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for MessageAdapterV1.
 * <p>
 * Create 04NOV2021
 *
 * @author alyman
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({MPFS3Helper.class, MessageAdapterV1Impl.class, ClassLoader.class, TLAuthzTokenFactory.class,
        PrefixLookupManagerVertex.class, VaultKeyLoader.class, KafkaOutboundMessageWrapper.class})
public class MessageAdapterV1ImplTest extends MPFTestBaseHelper {

    private static final String PREFIX = "prefix";

    private static final String MESSAGE_TYPE_1 = "messageType1";
    private static final String MESSAGE_TYPE_2 = "messageType2";
    private static final String MESSAGE_SERVICE = "messageService";
    private static final String KEY_ID = "keyID";
    private static final String TEST_SCHEMA = "testSchema";
    private static final String MPF_ID_1 = "mpfId1";
    private static final long CONSUMED_TIME = 1L;
    private static final long PROCESS_TIME = 10L;
    private static final long PUBLISH_TIME = 11L;
    private static final int SEQUENCE_NUMBER = 1;

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3Helper mpfs3HelperImpl;
    private static MPFS3Client mpfs3Client;

    private static Vertx vertx;
    private static PrefixLookupManagerVertex prefixLookupManager;
    private static TLAuthzTokenFactory tlAuthzTokenFactory;
    private static TLAuthzTokenClient tlAuthzTokenClient;

    private MessageInternal messageInternal;
    private static MessageAdapterV1Impl messageAdapterV1Impl;
    private static MessageAdapterV1Impl spiedMessageAdapter;
    private static MPFContextReqsCarrier contextReqs;
    private MPFKafkaMessageInternal kafkaMessageInternal;

    private static ClassLoader classLoader;

    @TLMessageHandler(
            messageType = "app1:decider-message-type:v1",
            messageService = "app1:decider-message-service:v1"
    )
    public static class TLDeciderTest extends TLDeciderMessageHandlerRx {

        @Override
        public Single<TLDeciderMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext,
                                                             TLObject payload) {
            System.out.println("processMessage.");
            return null;
        }
    }

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", MessageAdapterV1ImplTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", MessageAdapterV1ImplTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {

    }

    @Test
    public void test() {

    }
}