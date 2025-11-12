package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.api.context.headers.EventHeaders;

/**
 * Wrapper/Adapter class that provides a homogeneous interface @{link DnpHeaderData} on top of EventHeaders or
 * DNPMessageHeaderInternal.
 */
public class DnpHeaderDataAdapter implements DnpHeaderData {
    private final EventHeaders eventHeaders;

    /**
     * Construct a DnpHeaderData object from an EventHeaders object.
     *
     * @param eventHeaders the eventHeaders
     * @return a DnpHeaderData object
     */
    public static DnpHeaderData from(EventHeaders eventHeaders) {
        return new DnpHeaderDataAdapter(eventHeaders);
    }

    private DnpHeaderDataAdapter(EventHeaders eventHeaders) {
        if (eventHeaders == null) {
            throw new IllegalArgumentException("Cannot create a DnpHeaderHeaderAdapter from a "
                    + "null eventHeaders");
        }
        this.eventHeaders = eventHeaders;
    }

    @Override
    public String getLicensePlate() {
        return eventHeaders.licensePlate();
    }

    @Override
    public String getLocalizationCode() {
        return eventHeaders.localizationCode();
    }

    @Override
    public String getOwnerId() {
        return eventHeaders.ownerId();
    }

    @Override
    public String getNetworkNodeId() {
        return eventHeaders.networkNodeId();
    }

    @Override
    public String getAppName() {
        return eventHeaders.appName();
        //The message header field is called publishingAppName, but in the current implementation it will ALWAYS be
        //  overridden with the 'mpf-system' value if message header is present.
        //This is due to storing MPF values in a specific 'mpf-system' folder.
    }

    @Override
    public String getDataSpace() {
        return eventHeaders.dataSpace();
    }

    @Override
    public String getProcessNetworkId() {
        return eventHeaders.processNetworkId();
    }

    @Override
    public String getContextualOwner() {
        return eventHeaders.contextualOwner();
    }

    @Override
    public String getBusinessObject() {
        return eventHeaders.businessObject();
    }

    @Override
    public String getBaseObjectType() {
        return eventHeaders.baseObjectType();
    }

    @Override
    public String getPartnerNetworkNodeId() {
        return eventHeaders.partnerNetworkNodeId();
    }
}
