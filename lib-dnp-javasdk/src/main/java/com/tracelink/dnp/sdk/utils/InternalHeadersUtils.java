package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.Maps;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.utils.parser.Json;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class InternalHeadersUtils {

    /**
     * Make a copy of the given internal request headers.
     *
     * @param headers - Headers to copy
     * @return Copy
     */
    public static HeadersInternalRequestHeaderV2 cloneHeaders(HeadersInternalRequestHeaderV2 headers) {
        return Json.convertValue(headers, HeadersInternalRequestHeaderV2.class)
                .getOrElseGet(ex -> {
                    HeaderContextV2 existing = headers.getContext();
                    HeaderContextV2 contextV2 = new HeaderContextV2()
                            .withAuthzToken(existing.getAuthzToken())
                            .withEventId(uuid())
                            .withAppName(existing.getAppName())
                            .withOwnerId(existing.getOwnerId())
                            .withPublisher(existing.getPublisher())
                            .withTimestamp(utcNow());

                    return new HeadersInternalRequestHeaderV2()
                            .withEventName(headers.getEventName())
                            .withCorrelationId(headers.getCorrelationId())
                            .withLicensePlate(headers.getLicensePlate())
                            .withLocalizationCode(headers.getLocalizationCode())
                            .withDataspace(headers.getDataspace())
                            .withFromMethod(headers.getFromMethod())
                            .withStack(Maps.newHashMap(headers.getStack()))
                            .withSpanId(headers.getSpanId())
                            .withTraceId(headers.getTraceId())
                            .withEnableTracing(headers.getEnableTracing())
                            .withTraceparent(headers.getTraceparent())
                            .withTracestate(headers.getTracestate())
                            .withContextualOwner(headers.getContextualOwner())
                            .withProcessNetworkId(headers.getProcessNetworkId())
                            .withPartnerNetworkNodeId(headers.getPartnerNetworkNodeId())
                            .withBusinessObjectTypeId(headers.getBusinessObjectTypeId())
                            .withSubscriptionTopicName(headers.getSubscriptionTopicName())
                            .withContext(contextV2)
                            .withIsMock(false);
                });
    }
}
