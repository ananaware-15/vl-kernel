package com.tracelink.dnp.sdk.context.worldview.common;

/**
 * Dnp Generic Header interface.
 */
public interface DnpHeaderData {
    String getLicensePlate();

    String getLocalizationCode();

    String getOwnerId();

    String getNetworkNodeId();

    String getAppName();

    String getDataSpace();

    String getProcessNetworkId();

    String getContextualOwner();

    String getBusinessObject();

    String getBaseObjectType();

    String getPartnerNetworkNodeId();
}
