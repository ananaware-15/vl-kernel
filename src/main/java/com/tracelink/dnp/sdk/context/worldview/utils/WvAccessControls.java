package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.security.AccessControlHelper;
import com.tracelink.wv.utils.security.DataAccessControl;
import com.tracelink.wv.utils.security.RequestAccessControl;
import org.springframework.util.CollectionUtils;

import java.util.Map;
import java.util.Set;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.OWNER_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.OBJECT_TYPE;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_VERSION;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PARTNER_NODE_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PROCESS_NETWORK_ID;

import static org.apache.commons.lang3.StringUtils.isEmpty;


public class WvAccessControls {
    private final TLAuthzTokenClient tokenClient;
    private final boolean isLinkingOn;
    private final Set<String> linkingOffObjectTypes;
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
     * Check if user has access to read, update and delete
     *
     * @param targetObject keyRelative
     * @param accessControlFields    S3 accessControlFields
     * @param dnpHeaderData dnpHeaderData
     * @param isUpdate whether this is an update operation
     * @param schemaValidator schemaValidator
     * @return true if has access, else false
     * @throws Exception Exception
     */
    public boolean hasAccess(String targetObject,
                             Map<String, Object> accessControlFields,
                             DnpHeaderData dnpHeaderData,
                             boolean isUpdate,
                             SchemaValidator schemaValidator) throws Exception {

        var requestAccessControlBuilder =
                RequestAccessControl.builder(targetObject,
                        dnpHeaderData.getOwnerId(),
                        tokenClient.getMembershipNetworkNodeId(dnpHeaderData.getOwnerId(), dnpHeaderData.getAppName()),
                        isLinkingOn,
                        linkingOffObjectTypes,
                        isUpdate
                );

        if (dnpHeaderData.getProcessNetworkId() != null) {
            requestAccessControlBuilder.withProcessNetworkId(dnpHeaderData.getProcessNetworkId());
        }

        var requestAccessControl = requestAccessControlBuilder.build();

        DataAccessControl.Builder dataAccessControlBuilder =
                DataAccessControl.builder(accessControlFields.get(OWNER_ID).toString(),
                        accessControlFields.get(OBJECT_TYPE).toString(),
                        accessControlFields.get(SCHEMA_ID).toString(),
                        (Integer) accessControlFields.get(SCHEMA_VERSION));

        if (accessControlFields.get(PARTNER_NODE_ID) != null) {
            dataAccessControlBuilder.withPartnerNodeId(accessControlFields.get(PARTNER_NODE_ID).toString());
        }
        if (accessControlFields.get(PROCESS_NETWORK_ID) != null) {
            dataAccessControlBuilder.withProcessNetworkId(accessControlFields.get(PROCESS_NETWORK_ID).toString());
        }

        var dataAccessControl = dataAccessControlBuilder.build();

        return AccessControlHelper.hasAccess(requestAccessControl, dataAccessControl, schemaValidator);
    }

    /**
     * Check if linking is enabled. Linking is enabled if:
     * 1. LinkingOn flag is true and linkingOffObject list is empty OR
     * 2. LinkingOn flag is true and linkinOffObject list is not empty but the record's schema is NOT in the list
     *
     * @param schemaId schemaId of the record
     * @return isLinkingEnabled
     */
    public boolean isLinkingEnabled(String schemaId) {
        return isLinkingOn
                && (CollectionUtils.isEmpty(linkingOffObjectTypes)
                || (!CollectionUtils.isEmpty(linkingOffObjectTypes) && !linkingOffObjectTypes.contains(schemaId)));
    }

}
