package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;

public class InternalHeadersUtilsTest {

    @Test
    public void testCloneHeaders() {
        // Create test headers with all fields populated
        HeaderContextV2 context = new HeaderContextV2()
                .withAuthzToken("authToken")
                .withEventId("event123")
                .withAppName("testApp")
                .withOwnerId("owner123")
                .withPublisher("publisher")
                .withTimestamp(utcNow());

        Map<String, Object> stack = new HashMap<>();
        stack.put("key1", "value1");
        stack.put("key2", "value2");

        HeadersInternalRequestHeaderV2 originalHeaders = new HeadersInternalRequestHeaderV2()
                .withEventName("testEvent")
                .withCorrelationId("corr123")
                .withLicensePlate("license123")
                .withLocalizationCode("en-US")
                .withDataspace("default")
                .withFromMethod("testMethod")
                .withStack(stack)
                .withSpanId("span123")
                .withTraceId("trace123")
                .withContextualOwner("contextOwner")
                .withProcessNetworkId("process123")
                .withPartnerNetworkNodeId("partner123")
                .withBusinessObjectTypeId("business123")
                .withSubscriptionTopicName("topic123")
                .withContext(context)
                .withIsMock(false);

        // Clone the headers
        HeadersInternalRequestHeaderV2 clonedHeaders = InternalHeadersUtils.cloneHeaders(originalHeaders);

        // Assert that the clone is not the same instance as the original
        assertNotSame(originalHeaders, clonedHeaders);

        // Verify all fields were copied correctly
        assertEquals(originalHeaders.getEventName(), clonedHeaders.getEventName());
        assertEquals(originalHeaders.getCorrelationId(), clonedHeaders.getCorrelationId());
        assertEquals(originalHeaders.getLicensePlate(), clonedHeaders.getLicensePlate());
        assertEquals(originalHeaders.getLocalizationCode(), clonedHeaders.getLocalizationCode());
        assertEquals(originalHeaders.getDataspace(), clonedHeaders.getDataspace());
        assertEquals(originalHeaders.getFromMethod(), clonedHeaders.getFromMethod());
        assertEquals(originalHeaders.getSpanId(), clonedHeaders.getSpanId());
        assertEquals(originalHeaders.getTraceId(), clonedHeaders.getTraceId());
        assertEquals(originalHeaders.getContextualOwner(), clonedHeaders.getContextualOwner());
        assertEquals(originalHeaders.getProcessNetworkId(), clonedHeaders.getProcessNetworkId());
        assertEquals(originalHeaders.getPartnerNetworkNodeId(), clonedHeaders.getPartnerNetworkNodeId());
        assertEquals(originalHeaders.getBusinessObjectTypeId(), clonedHeaders.getBusinessObjectTypeId());
        assertEquals(originalHeaders.getSubscriptionTopicName(), clonedHeaders.getSubscriptionTopicName());

        // Stack should be equal but not the same instance
        assertNotSame(originalHeaders.getStack(), clonedHeaders.getStack());
        assertEquals(originalHeaders.getStack(), clonedHeaders.getStack());

        // Context fields should be preserved except for eventId and timestamp which are regenerated
        HeaderContextV2 originalContext = originalHeaders.getContext();
        HeaderContextV2 clonedContext = clonedHeaders.getContext();
        assertEquals(originalContext.getAuthzToken(), clonedContext.getAuthzToken());
        assertEquals(originalContext.getAppName(), clonedContext.getAppName());
        assertEquals(originalContext.getOwnerId(), clonedContext.getOwnerId());
        assertEquals(originalContext.getPublisher(), clonedContext.getPublisher());

        // isMock should be false in the clone regardless of original value
        assertFalse(clonedHeaders.getIsMock());
    }
}
