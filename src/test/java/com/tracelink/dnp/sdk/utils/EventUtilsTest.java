package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.externalresponseheaderv1.HeadersExternalResponseHeaderV1;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import io.vertx.reactivex.core.Vertx;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.junit.Assert.*;
import static org.powermock.api.mockito.PowerMockito.mock;

@SuppressWarnings({"unchecked", "rawtypes"})
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore( {"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest( {})
public class EventUtilsTest {

    @Mock
    private ContextLogger contextLogger;

    @Test
    public void convertHeadersInternalToExternalV1SuccessEmptyErr() {
        Vertx vertx = mock(Vertx.class);
        EventUtils eventUtils = new EventUtils(vertx, contextLogger);

        HeadersInternalResponseHeaderV2 internalHeader = new HeadersInternalResponseHeaderV2()
                .withIsErr(true)
                .withEventName("Random")
                .withErrCode("");
        String code = "";
        HeadersExternalResponseHeaderV1 extHeader = eventUtils.convertHeadersInternalToExternalV1(internalHeader, code);
        assertEquals("Get Headers should fail", "200_OK",extHeader.getErrCode());
    }

    @Test
    public void convertHeadersInternalToExternalV1SuccessNullErr() {
        Vertx vertx = mock(Vertx.class);
        EventUtils eventUtils = new EventUtils(vertx, contextLogger);

        HeadersInternalResponseHeaderV2 internalHeader = new HeadersInternalResponseHeaderV2()
                .withIsErr(true)
                .withEventName("Random")
                .withErrCode(null);
        String code = "";
        HeadersExternalResponseHeaderV1 extHeader = eventUtils.convertHeadersInternalToExternalV1(internalHeader, code);
        assertEquals("Get Headers should fail", "200_OK",extHeader.getErrCode());
    }
}