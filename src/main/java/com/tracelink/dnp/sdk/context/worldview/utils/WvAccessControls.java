package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;

import java.util.Map;
import java.util.Set;

import static java.util.Objects.isNull;
import static org.apache.commons.lang3.StringUtils.isEmpty;


public class WvAccessControls {
    private TLAuthzTokenClient tokenClient;
    private boolean isLinkingOn;
    private Set<String> linkingOffObjectTypes;
    private final ContextLogger contextLogger;


    private WvAccessControls(TLAuthzTokenClient tokenClient,
                             boolean isLinkingOn,
                             Set<String> linkingOffObjectTypes,
                             ContextLogger contextLogger) {
        this.tokenClient = tokenClient;
        this.isLinkingOn = isLinkingOn;
        this.linkingOffObjectTypes = linkingOffObjectTypes;
        this.contextLogger = contextLogger;
    }

    /**
     * Create a new instance
     * @param tokenClient           Instance of TLAuthzTokenClient
     * @param isLinkingOn           is linking enabled at module level
     * @param linkingOffObjectTypes objects types for which linking is turned off
     * @param contextLogger         context logger
     * @return WvAccessControls
     */
    public static WvAccessControls create(TLAuthzTokenClient tokenClient,
                                          boolean isLinkingOn,
                                          Set<String> linkingOffObjectTypes,
                                          ContextLogger contextLogger) {
        return new WvAccessControls(tokenClient, isLinkingOn, linkingOffObjectTypes, contextLogger);
    }

    public TLAuthzTokenClient getTokenClient() {
        return tokenClient;
    }

    public boolean isLinkingOn() {
        return isLinkingOn;
    }

    public Set<String> getLinkingOffObjectTypes() {
        return linkingOffObjectTypes;
    }

    /**
     * Check if company associated with the user's authz token is the owner of the app
     *
     * @param ownerId   ownerId from the event header
     * @return boolean
     */
    public boolean isAppOwner(String ownerId) {

        boolean result = false;
        if (!isEmpty(ownerId)) {
            result = ownerId.equals(tokenClient.getNetworkNodeId());
        }
        return result;

    }

    /**
     * Return the partner node ids for this app that are associated with this user's company
     * @param dnpHeaderData dnp header data
     * @return partnerNodeIds
     */
    public Set<String> getPartnerNodeIds(DnpHeaderData dnpHeaderData) {
        Set<String> membershipNetworkNodeIds = tokenClient.getMembershipNetworkNodeId(
                dnpHeaderData.getOwnerId(),
                dnpHeaderData.getAppName());
        membershipNetworkNodeIds.remove(dnpHeaderData.getOwnerId());
        return membershipNetworkNodeIds;
    }

    /**
     * Check if user has owner access to read, update and delete
     *
     * @param targetObject targetObject
     * @param ownerId ownerId
     * @return true if has access, else false
     */
    private boolean hasOwnerAccess(String targetObject, String ownerId) {
        contextLogger.debug("Checking if the user has owner access on key:{}", targetObject);
        boolean result = false;

        if (isNull(tokenClient)) {
            contextLogger.debug("tokenClient is null, hence returning false");
            return false;
        }

        if (!isEmpty(ownerId)) {
            result = ownerId.equals(tokenClient.getNetworkNodeId());
        }

        contextLogger.debug("Checking if the user has owner access on key:{}, result:{}", targetObject, result);
        return result;
    }

    private boolean hasPartnerAccess(String targetObject, String partnerNodeId, DnpHeaderData dnpHeaderData) {
        contextLogger.debug("Checking if the user has partner access on key:{}", targetObject);
        boolean result = false;

        if (isNull(tokenClient)) {
            contextLogger.debug("tokenClient is null, hence returning false");
            return false;
        }

        if (!isEmpty(dnpHeaderData.getOwnerId()) && !isEmpty(dnpHeaderData.getAppName())) {
            result = tokenClient.getMembershipNetworkNodeId(
                    dnpHeaderData.getOwnerId(),
                    dnpHeaderData.getAppName())
                    .contains(partnerNodeId);
        }

        contextLogger.debug("Checking if the user has partner access on key:{}, result:{}", targetObject, result);
        return result;
    }

    /**
     * Check if user has access to read, update and delete
     *
     * @param targetObject keyRelative
     * @param accessControlFields    S3 accessControlFields
     * @param dnpHeaderData dnpHeaderData
     * @return true if has access, else false
     */
    public boolean hasAccess(String targetObject,
                             Map<String, String> accessControlFields,
                             DnpHeaderData dnpHeaderData) {
        // accessControlFields should not be null
        if (isNull(accessControlFields)) {
            return false;
        }

        final String ownerId = accessControlFields.getOrDefault(BaseWorldviewClient.OWNER_ID, null);
        final String partnerNodeId = accessControlFields.getOrDefault(BaseWorldviewClient.PARTNER_NODE_ID, null);
        final String objectType = accessControlFields.getOrDefault(BaseWorldviewClient.OBJECT_TYPE, null);

        // keyRelative, ownerId should not be empty
        if (isEmpty(targetObject) || isEmpty(ownerId)) {
            return false;
        }

        // check if the user has ownerAccess (this is needed regardless of whether linking is ON or OFF)
        boolean result = hasOwnerAccess(targetObject, ownerId);

        // if linking is OFF, return ownerAccess result
        if (!isLinkingOn) {
            return result;
        }

        // if partnerNodeId does not exist, return ownerAccess result
        if (isEmpty(partnerNodeId)) {
            return result;
        }

        // if the objectType belongs to objectTypes for which linking is turned off, skip checking for partnerAccess
        if (!isEmpty(objectType) && !isNull(linkingOffObjectTypes) && linkingOffObjectTypes.contains(objectType)) {
            return result;
        } else {
            // else, check for partnerAccess
            result = result && hasPartnerAccess(targetObject, partnerNodeId, dnpHeaderData);
        }

        return result;
    }

    public boolean isLinkingEnabled(String schemaId) {
        return isLinkingOn
                && (!isNull(linkingOffObjectTypes) || !linkingOffObjectTypes.contains(schemaId));
    }
}
