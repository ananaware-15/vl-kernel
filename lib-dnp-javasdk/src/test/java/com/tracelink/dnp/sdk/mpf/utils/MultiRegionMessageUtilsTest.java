/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.utils.PojoSchemaUtils;
import com.tracelink.dnp.sdk.utils.Utils;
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

import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_TL_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockNotificationMessage;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

/**
 * Test class for multi-region message utils.
 * Created on 24Mar2023
 *
 * @author Jackson Powell
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
public class MultiRegionMessageUtilsTest extends MPFTestBaseHelper{

    private ContextLogger contextLogger;

    @BeforeClass
    public static void beforeClass() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MessageUtilsTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MessageUtilsTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void before() throws Exception {
        init();
        contextLogger = UnitTestUtils.createUnitTestLogger(getClass());
    }

    @Test
    public void testGetCurrentTLRegion() {
        MultiRegionMessageUtils.getCurrentTLRegion(contextLogger)
                .test()
                .assertNoErrors()
                .assertValue(Optional.of(CURRENT_TL_REGION));
        MultiRegionMessageUtils.getCurrentTLRegion(regionUtils, contextLogger)
                .test()
                .assertNoErrors()
                .assertValue(Optional.of(CURRENT_TL_REGION));
        when(regionUtils.getTlRegion(anyString())).thenReturn(Single.error(new RuntimeException("Expected error")));
        MultiRegionMessageUtils.getCurrentTLRegion(contextLogger)
                .test()
                .assertNoErrors()
                .assertValue(Optional.empty());
        MultiRegionMessageUtils.getCurrentTLRegion(regionUtils, contextLogger)
                .test()
                .assertNoErrors()
                .assertValue(Optional.empty());
    }

    @Test
    public void testGetDestinationTLRegion() {
        assertEquals(Optional.empty(), MultiRegionMessageUtils.getDestinationTLRegion(null));
        assertEquals(Optional.empty(), MultiRegionMessageUtils.getDestinationTLRegion(new MessageOptions()));
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        assertEquals(Optional.of(OTHER_REGION), MultiRegionMessageUtils.getDestinationTLRegion(messageOptions));
    }

    @Test
    public void testIsOutgoingMessageMultiRegion() {
        Message message = createMockNotificationMessage(contextLogger);
        assertFalse(MultiRegionMessageUtils.isOutgoingMessageMultiRegion(message));
        assertTrue(MultiRegionMessageUtils.isOutgoingMessageMultiRegion(message.withOriginatingTLRegion(null)));
        assertFalse(MultiRegionMessageUtils.isOutgoingMessageMultiRegion(message.withDestinationTLRegion(null)));
        assertTrue(MultiRegionMessageUtils.isOutgoingMessageMultiRegion(message
                .withOriginatingTLRegion(CURRENT_TL_REGION).withDestinationTLRegion(OTHER_REGION)));
    }

    @Test
    public void testCreateForwardingOutboundPayloads() {
        String mockMessageFile = "transfer/default/mpf-system/owner/20230303/messageFile";
        String mockEncodedMessage = "{messageProcessingId: messageFile}";
        ForwardingOutboundMpfMessageV1 messageFileOutboundPayload =
                MultiRegionMessageUtils.createOutboundPayloadWithMessageFile(mockMessageFile, OTHER_REGION);
        ForwardingOutboundMpfMessageV1 encodedMessageOutboundPayload =
                MultiRegionMessageUtils.createOutboundPayloadWithEncodedMessage(mockEncodedMessage, OTHER_REGION);
        assertEquals(OTHER_REGION, messageFileOutboundPayload.getData().getDestinationTLRegion());
        assertEquals(OTHER_REGION, encodedMessageOutboundPayload.getData().getDestinationTLRegion());
        assertEquals(mockMessageFile, messageFileOutboundPayload.getData().getPresignedS3MessageFile());
        assertEquals(mockEncodedMessage, encodedMessageOutboundPayload.getData().getAppS3Message());
        assertNull(messageFileOutboundPayload.getData().getAppS3Message());
        assertNull(encodedMessageOutboundPayload.getData().getPresignedS3MessageFile());
    }
}
