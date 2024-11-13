package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.testutils.mocks.context.DnpContextMockBuilder;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.junit.Test;

import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DnpMessageProcessorRxV2Test {

    @Test
    public void testVerifyPolicy() {
        var ep = "testMessageHandlerName";
        var context = DnpContextMockBuilder.builder()
                .enableLogging(true)
                .withPolicyVerifyResponse(ep, true)
                .build();
        //spying on the policy client so that we can track what methods are being invoked on it
        var spyPolicy = spy(context.policy());
        when(context.policy()).thenReturn(spyPolicy);

        var moduleCfg = JsonObject.of(Map.of("enableHandlerEnforcement", true));
        MPFIntermediateMessageV2 input = mock(MPFIntermediateMessageV2.class);
        when(input.getContext()).thenReturn(context);

        var processor = new DnpMessageProcessorRxV2() {
        };
        var payload = new TLJsonObject();
        processor.verifyPolicy(moduleCfg, ep, context.log(), input, payload)
                .test()
                .assertNoErrors();

        verify(spyPolicy, atLeastOnce()).verify(anyString());
        //the new changes will not call the method that uses the message payload
        verify(spyPolicy, never()).verify(anyString(), any(JsonObject.class));
    }
}