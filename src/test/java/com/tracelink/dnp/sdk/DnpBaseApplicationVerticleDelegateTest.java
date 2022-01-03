package com.tracelink.dnp.sdk;

import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Map;

import static org.junit.Assert.assertEquals;

public class DnpBaseApplicationVerticleDelegateTest {

    @Test
    public void testCreateStartupHeaders() {
        ModuleContext mc = Mockito.mock(ModuleContext.class);
        Mockito.when(mc.getAppName()).thenReturn("testApp");

        JsonObject config = JsonObject.of(
                Map.of("initialOutboundDataSpace", "default",
                        "initialOwner", GlobalConstants.PROMETHEUS_OWNER_ID));

        TLApplicationVerticle parentVerticle = new TLApplicationVerticle();
        parentVerticle.init(Vertx.vertx(), Mockito.mock(Context.class));
        parentVerticle.baseLogger = Utils.createStartUpLogger(TLApplicationVerticle.class, mc);
        parentVerticle.setMessageRegistries(new MPFMessagePipelineManagerRegistry(), new TLMessageHandlerRegistry());
        parentVerticle.moduleContext = ModuleContext.builder().withModuleClassLoader(this.getClass().getClassLoader()).build();
        DnpBaseApplicationVerticleDelegate delegate = new DnpApplicationVerticleDelegate(parentVerticle);
        HeadersInternalRequestHeaderV2 headers = delegate.createStartupHeaders(mc, config);
        assertEquals("testApp", headers.getContext().getAppName());
        assertEquals("", headers.getContext().getAuthzToken());
        assertEquals(GlobalConstants.PROMETHEUS_OWNER_ID, headers.getContext().getOwnerId());
        assertEquals("default", headers.getDataspace());
        assertEquals(delegate.defaultLogger.getLicensePlate(), headers.getLicensePlate());
    }
}