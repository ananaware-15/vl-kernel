package com.tracelink.tde.sdk.utils;

import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.api.context.Context;


import java.util.Date;

public class EventUtils {

    private Context context;
    private String address;
    private HeaderContextV1 contextV1 = new  HeaderContextV1();

    /**
     * Utility Class for Building Event Headers
     * @param context extracts headers from this
     * @param address address of the eventBus
     */
    public EventUtils(Context context, String address) {
        this.context = context;
        this.address = address;
    }

    /**
     * Function for getting the headers
     * @return headers
     */
    public HeadersInternalRequestHeaderV1 getHeaders() {
        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();

        // TODO Discussion to be done on handling the AUTHZ Token
        contextV1.withAuthzToken("Authz")
                .withEventId(Utils.uid())
                .withOwnerId(Utils.uid())
                .withPublisher(Utils.uid())
                .withTimestamp(new Date().getTime());

        header.withEventName(address)
                .withEventVersion("v1")
                .withContext(contextV1)
                .withLicensePlate(this.context.eventHeaders().licensePlate())
                .withLocalizationCode(this.context.eventHeaders().localizationCode())
                .withIsMock(true);

        return header;
    }
}
