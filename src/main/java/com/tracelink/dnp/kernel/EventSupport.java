package com.tracelink.dnp.kernel;


import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;

/**
 * Helper class for the kernal to send events to the applications.
 */
public class EventSupport {

    /**
     * Creates the headers for the even
     * @param eventName The event name
     * @return The header information.
     */
    public HeadersInternalRequestHeaderV2 createHeaders(String eventName) {
        HeadersInternalRequestHeaderV2 headerV2 = new HeadersInternalRequestHeaderV2();
        headerV2.setEventName(eventName);
        headerV2.setIsMock(true);
        headerV2.setLicensePlate("lis");
        headerV2.setLocalizationCode("loc");
        headerV2.setCorrelationId("abcc");
        return headerV2;
    }

}
