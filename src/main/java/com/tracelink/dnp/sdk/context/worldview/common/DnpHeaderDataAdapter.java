package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;

/**
 * Wrapper/Adapter class that provides a homogeneous interface @{link DnpHeaderData} on top of EventHeaders or
 * DNPMessageHeaderInternal.
 */
public class DnpHeaderDataAdapter implements DnpHeaderData {
    private EventHeaders eventHeaders;
    private DNPMessageHeaderInternal messageHeaderInternal;

    /**
     * Construct a DnpHeaderData object from an EventHeaders object.
     *
     * @param eventHeaders the eventHeaders
     * @return a DnpHeaderData object
     */
    public static DnpHeaderData from(EventHeaders eventHeaders) {
        return new DnpHeaderDataAdapter(eventHeaders);
    }

    /**
     * Construct a DnpHeaderData object from an DNPMessageHeaderInternal object.
     *
     * @param dnpMessageHeaderInternal the messageHeader
     * @return a DnpHeaderData object
     */
    public static DnpHeaderData from(DNPMessageHeaderInternal dnpMessageHeaderInternal) {
        return new DnpHeaderDataAdapter(dnpMessageHeaderInternal);
    }

    private DnpHeaderDataAdapter(EventHeaders eventHeaders) {
        if (eventHeaders == null) {
            throw new IllegalArgumentException("Cannot create a DnpHeaderHeaderAdapter from a "
                    + "null eventHeaders");
        }
        this.eventHeaders = eventHeaders;
    }

    private DnpHeaderDataAdapter(DNPMessageHeaderInternal messageHeaderInternal) {
        if (messageHeaderInternal == null) {
            throw new IllegalArgumentException("Cannot create a DnpHeaderHeaderAdapter from a "
                    + "null messageHeaderInternal");
        }
        this.messageHeaderInternal = messageHeaderInternal;
    }

    private boolean notNull(Object object) {
        return object != null;
    }

    @Override
    public String getLicensePlate() {
        return notNull(eventHeaders) ? eventHeaders.licensePlate() :
                messageHeaderInternal.getLicensePlate();
    }

    @Override
    public String getLocalizationCode() {
        return notNull(eventHeaders) ? eventHeaders.localizationCode() :
                messageHeaderInternal.getLocalizationCode();
    }

    @Override
    public String getOwnerId() {
        return notNull(eventHeaders) ? eventHeaders.ownerId() :
                messageHeaderInternal.getOwnerId();
    }

    @Override
    public String getNetworkNodeId() {
        return notNull(eventHeaders) ? eventHeaders.networkNodeId() :
                messageHeaderInternal.getNetworkNodeId();
    }

    @Override
    public String getAppName() {
        return notNull(eventHeaders) ? eventHeaders.appName() :
                messageHeaderInternal.getPublishingAppName();
        //The message header field is called publishingAppName, but in the current implementation it will ALWAYS be
        //  overridden with the 'mpf-system' value if message header is present.
        //This is due to storing MPF values in a specific 'mpf-system' folder.
    }

    @Override
    public String getDataSpace() {
        return notNull(eventHeaders) ? eventHeaders.dataSpace() :
                messageHeaderInternal.getDataSpace();
    }

    @Override
    public String getProcessNetworkId() {
        return notNull(eventHeaders) ? eventHeaders.processNetworkId() :
                messageHeaderInternal.getProcessNetworkId();
    }

    @Override
    public String getContextualOwner() {
        return notNull(eventHeaders) ? eventHeaders.contextualOwner() :
                messageHeaderInternal.getContextualOwner();
    }


}
