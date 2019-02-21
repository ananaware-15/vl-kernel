package com.tracelink.tde.kernel;

import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;

/**
 * Helper class for the kernal to send events to the applications.
 */
public class EventSupport {

    /**
     * Creates the headers for the even
     * @param eventName The event name
     * @return The header information.
     */
    public HeadersInternalRequestHeaderV1 createHeaders(String eventName) {
        HeadersInternalRequestHeaderV1 headerV1 = new HeadersInternalRequestHeaderV1();
        headerV1.setEventName(eventName);
        headerV1.setEventVersion("v1");
        headerV1.setIsMock(true);
        headerV1.setLicensePlate("lis");
        headerV1.setLocalizationCode("loc");
        headerV1.setCorrelationId("abcc");
        return headerV1;
    }

}
