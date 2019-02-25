package com.tracelink.tde.sdk.utils;

import com.tracelink.tde.api.context.EventHeaders;
import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.externalrequestheaderv1.HeadersExternalRequestHeaderV1;
import com.tracelink.tde.pojos.headers.externalresponseheaderv1.HeadersExternalResponseHeaderV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.pojos.headers.internalresponseheaderv1.HeadersInternalResponseHeaderV1;

import java.util.Date;
import java.util.Locale;

import static com.tracelink.tde.sdk.utils.Utils.uuid;

public class EventUtils {

    public EventUtils() {
    }

    /**
     * Function for creating the headers
     *
     * @param existingHeader - existing header to build new header from
     * @return Internal header
     */
    public HeadersInternalRequestHeaderV1 createHeader(EventHeaders existingHeader) {
        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();

        HeaderContextV1 contextV1 = new HeaderContextV1();
        // TODO Discussion to be done on handling the AUTHZ Token
        contextV1.withAuthzToken("Authz")
                .withEventId(uuid())
                .withOwnerId(uuid())
                .withPublisher(uuid())
                .withTimestamp(new Date().getTime());

        header.withEventName(existingHeader.eventTopic())
                .withContext(contextV1)
                .withLicensePlate(existingHeader.licensePlate())
                .withLocalizationCode(existingHeader.localizationCode())
                .withIsMock(true);

        return header;
    }

    /**
     * Convert external header to internal header
     *
     * @param externalHeader - External header to convert
     * @return headers - internal headers
     */
    public HeadersInternalRequestHeaderV1
            convertHeaderExternalToInternal(HeadersExternalRequestHeaderV1 externalHeader) {
        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();

        HeaderContextV1 contextV1 = new HeaderContextV1();
        // TODO Discussion to be done on handling the AUTHZ Token
        contextV1.withAuthzToken("Authz")
                .withEventId(uuid())
                .withOwnerId(uuid())
                .withPublisher(uuid())
                .withTimestamp(new Date().getTime());

        header.withEventName(externalHeader.getEventName())
                .withContext(contextV1)
                .withLicensePlate(uuid())
                .withLocalizationCode(Locale.US.getISO3Country())
                .withIsMock(false);

        return header;
    }


    /**
     * Convert internal header to external header
     *
     * @param internalHeader - Internal header to convert
     * @return headers - external headers
     */
    public HeadersExternalResponseHeaderV1
            convertHeadersInternalToExternal(HeadersInternalResponseHeaderV1 internalHeader) {
        HeadersExternalResponseHeaderV1 header = new HeadersExternalResponseHeaderV1();

        header.withEventName(internalHeader.getEventName())
                .withCorrelationId(internalHeader.getCorrelationId())
                .withErrCode(internalHeader.getErrCode())
                .withIsErr(internalHeader.getIsErr())
                .withOwnerId(internalHeader.getOwnerId())
                .withErrMsg(internalHeader.getErrMsg());

        return header;
    }

    /**
     * Create Error response header
     *
     * @param code - Error code
     * @param errorMsg - Error message
     * @return headers - external headers
     */
    public HeadersExternalResponseHeaderV1 createErrorHeader(int code, String errorMsg) {
        HeadersExternalResponseHeaderV1 header = new HeadersExternalResponseHeaderV1();

        header.withEventName("unknown")
                .withCorrelationId("")
                .withErrCode(Integer.toString(code))
                .withIsErr(true)
                .withOwnerId("")
                .withErrMsg(errorMsg);

        return header;
    }
}
