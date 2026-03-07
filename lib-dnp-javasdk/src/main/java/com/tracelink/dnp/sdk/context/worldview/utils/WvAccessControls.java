package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.security.AccessControlHelper;
import com.tracelink.wv.utils.security.DataAccessControl;
import com.tracelink.wv.utils.security.RequestAccessControl;
import org.apache.commons.lang3.tuple.Pair;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.OWNER_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PARTNER_NETWORK_NODE_IDS;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_VERSION;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PARTNER_NETWORK_NODE_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PROCESS_NETWORK_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SOLUTION_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SUBTYPE;
import static java.util.Objects.isNull;

public class WvAccessControls {
    private TLAuthzTokenClient tokenClient;
    private boolean isLinkingOn;
    private Set<String> linkingOffObjectTypes;
    private final ContextLogger contextLogger;
    private boolean isAccessControlsDisabled;

    private WvAccessControls(TLAuthzTokenClient tokenClient,
                             boolean isLinkingOn,
                             Set<String> linkingOffObjectTypes,
                             ContextLogger contextLogger,
                             boolean isAccessControlsDisabled) {
        this.tokenClient = tokenClient;
        this.isLinkingOn = isLinkingOn;
        this.linkingOffObjectTypes = linkingOffObjectTypes;
        this.contextLogger = contextLogger;
        this.isAccessControlsDisabled = isAccessControlsDisabled;
    }

    /**
     * Create a new instance
     *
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
        return new WvAccessControls(tokenClient, isLinkingOn, linkingOffObjectTypes, contextLogger, false);
    }

    /**
     * Create a new instance
     *
     * @param tokenClient              Instance of TLAuthzTokenClient
     * @param isLinkingOn              is linking enabled at module level
     * @param linkingOffObjectTypes    objects types for which linking is turned off
     * @param contextLogger            context logger
     * @param isAccessControlsDisabled is access control checks turned off
     * @return WvAccessControls
     */
    public static WvAccessControls create(TLAuthzTokenClient tokenClient,
                                          boolean isLinkingOn,
                                          Set<String> linkingOffObjectTypes,
                                          ContextLogger contextLogger,
                                          boolean isAccessControlsDisabled) {
        return new WvAccessControls(tokenClient, isLinkingOn, linkingOffObjectTypes,
                contextLogger, isAccessControlsDisabled);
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

    public boolean isAccessControlsDisabled() {
        return isAccessControlsDisabled;
    }

    public void setAccessControlsDisabled(boolean accessControlsDisabled) {
        this.isAccessControlsDisabled = accessControlsDisabled;
    }

    /**
     *
     * @param accessControlFields   record or document accessControlFields
     * @param requestAccessControl  access control fields from requester
     * @param clientSchemaManager       clientSchemaManager
     * @param isUpdate            true if the operation modifies the object (update/delete); false for read-only
     * @return true if has access, else false
     * @throws Exception Exception
     */
    public boolean hasAccess(Map<String, Object> accessControlFields,
                             RequestAccessControl requestAccessControl,
                             ClientSchemaManager clientSchemaManager,
                             Boolean isUpdate) throws Exception {

        if (isAccessControlsDisabled || PropertiesUtils.isLocal()) {
            contextLogger.info("Access controls are disabled. Either the 'isAccessControlsDisabled' flag in the "
                    + "WvAccessControls is set to true or the app is running locally.");
            return true;
        }

        var dataAccessControlAndSchema = prepareDataAccessControl(accessControlFields, clientSchemaManager);
        var dataAccessControl = dataAccessControlAndSchema.getLeft();
        var schema = dataAccessControlAndSchema.getRight();

        var ow = Json.IMPL.getPrettyMapper().writer().withDefaultPrettyPrinter();
        contextLogger.debug(() -> logObjectContent(ow, requestAccessControl));
        contextLogger.debug(() -> logObjectContent(ow, dataAccessControl));

        return AccessControlHelper.hasAccess(requestAccessControl, dataAccessControl,
                schema, contextLogger, isUpdate);
    }

    /**
     * Evaluates whether the caller has access to the specified target object using the object's
     * access-control metadata and the request context. This overload assumes the object is
     * unmodeled (schema-independent) and does not include base object or business object
     * context in the evaluation.
     *
     * @param targetObjectId      the identifier of the target object (e.g., a primary key or
     *                            storage key) whose access is being evaluated
     * @param accessControlFields a map of access-control fields associated with the object or record
     *                            (e.g., OWNER_ID, SCHEMA_ID, SCHEMA_VERSION, PARTNER_NETWORK_NODE_ID(S),
     *                            PROCESS_NETWORK_ID, SUBTYPE, SOLUTION_ID)
     * @param dnpHeaderData       contextual DNP header data for the request, including information such as
     *                            owner ID, application name, and process network ID
     * @param isUpdate            true if the operation modifies the object (update/delete); false for read-only
     * @param clientSchemaManager the schema manager used to resolve schemas when evaluating access for modeled objects
     *                            (if SCHEMA_ID is present in the access control fields)
     * @param solutionId          Solution id from the solutionClient
     * @return true if the caller is authorized to access the target object; false otherwise
     * @throws Exception if an error occurs while preparing or evaluating access control
     */
    public boolean hasAccess(String targetObjectId,
                             Map<String, Object> accessControlFields,
                             DnpHeaderData dnpHeaderData,
                             boolean isUpdate,
                             ClientSchemaManager clientSchemaManager,  String solutionId) throws Exception {
        return hasAccessInternal(targetObjectId, accessControlFields, dnpHeaderData, isUpdate,
                clientSchemaManager, false, solutionId);
    }

    /**
     * Determines whether the caller has access to the specified object based on the object's
     * access-control metadata and contextual request information.
     *
     * @param targetObjectId       the identifier of the target object (for example, a primary key
     *                             or storage key) whose access is being evaluated
     * @param accessControlFields  a map of access-control fields associated with the object or record
     *                             (e.g., OWNER_ID, SCHEMA_ID, SCHEMA_VERSION, PARTNER_NETWORK_NODE_ID(S),
     *                             PROCESS_NETWORK_ID, SUBTYPE, SOLUTION_ID)
     * @param dnpHeaderData        contextual DNP header data for the request, including information such as
     *                             owner ID, application name, base object type, business object, and process network ID
     * @param isUpdate             true if the operation modifies the object (update/delete);
     *                             false if it is a read-only operation
     * @param clientSchemaManager  the schema manager used to resolve schemas when evaluating access for modeled objects
     * @param isObjectModeled      true if the object is modeled (schema-based)
     *                             and the evaluation should include base object type
     *                             and business object context; false for unmodeled objects
     * @param solutionId           solution id from the current solutionClient
     * @return true if the caller is authorized to access the target object; false otherwise
     * @throws Exception if an error occurs while preparing or evaluating access control
     */
    public boolean hasAccess(String targetObjectId,
                             Map<String, Object> accessControlFields,
                             DnpHeaderData dnpHeaderData,
                             boolean isUpdate,
                             ClientSchemaManager clientSchemaManager,
                             boolean isObjectModeled, String solutionId) throws Exception {
        return hasAccessInternal(targetObjectId, accessControlFields, dnpHeaderData, isUpdate,
                clientSchemaManager, isObjectModeled, solutionId);
    }

    /**
     * Check if user has access to read, update and delete for unmodeled or modeled object only
     *
     * @param targetObjectId        identifier for target object e.g. primary key for TLDB or key relative for s3
     * @param accessControlFields   record or document accessControlFields
     * @param dnpHeaderData         dnpHeaderData
     * @param isUpdate              whether this is an update operation
     * @param clientSchemaManager       clientSchemaManager
     * @param isObjectModeled       whether operations is modeled
     * @return true if has access, else false
     * @throws Exception Exception
     */
    private boolean hasAccessInternal(String targetObjectId,
                             Map<String, Object> accessControlFields,
                             DnpHeaderData dnpHeaderData,
                             boolean isUpdate,
                             ClientSchemaManager clientSchemaManager,
                             boolean isObjectModeled, String solutionId) throws Exception {

        if (isAccessControlsDisabled || PropertiesUtils.isLocal()) {
            contextLogger.info("Access controls are disabled. Either the 'isAccessControlsDisabled' flag in the "
                    + "WvAccessControls is set to true or the app is running locally.");
            return true;
        }
        // Initially, S3 imported file will not have ownerId, hence skipping the AC
        if (isNull(accessControlFields.get(OWNER_ID))) {
            return true;
        }

        var requestAccessControlBuilder =
                RequestAccessControl.builder(targetObjectId,
                        dnpHeaderData.getOwnerId(),
                        isLinkingOn,
                        linkingOffObjectTypes,
                        isUpdate
                );

        contextLogger.info(
                "AccessControl DNP HeaderData: ownerId='{}', appName='{}',"
                        + " processNetworkId='{}', processNetworkIdIsNull={},"
                        + " processNetworkIdIsBlank={}",
                dnpHeaderData.getOwnerId(),
                dnpHeaderData.getAppName(),
                dnpHeaderData.getProcessNetworkId(),
                dnpHeaderData.getProcessNetworkId() == null,
                dnpHeaderData.getProcessNetworkId().isBlank());

        if (tokenClient != null) {
            // when linking is off for system app during module startup, authz token
            // is not available

            requestAccessControlBuilder.withAppMembershipNetworkNodeIds(
                    tokenClient.getMembershipNetworkNodeId(
                            dnpHeaderData.getOwnerId(), dnpHeaderData.getAppName()));

            // TL-101489: Some apps use a startup DNP context — for this, processNetworkId in the header will be empty
/*            if (dnpHeaderData.getProcessNetworkId() != null && !dnpHeaderData.getProcessNetworkId().isEmpty()) {*/
            requestAccessControlBuilder.withProcessNetworkInfo(dnpHeaderData.getProcessNetworkId(),
                    tokenClient.getProcessNetworkMembershipNetworkNodeIds(dnpHeaderData.getProcessNetworkId()));

            WvUtils.setProcessTeamMembershipsForPN(dnpHeaderData.getProcessNetworkId(), tokenClient,
                    contextLogger, requestAccessControlBuilder);
/*            }*/

            WvUtils.setProcessTeamMembershipsForApp(dnpHeaderData.getOwnerId(), dnpHeaderData.getAppName(),
                    tokenClient, contextLogger, requestAccessControlBuilder);

        }
        if (isObjectModeled) {
            requestAccessControlBuilder.withBaseObjectType(dnpHeaderData.getBaseObjectType());
            requestAccessControlBuilder.withBusinessObject(dnpHeaderData.getBusinessObject());
        }
        requestAccessControlBuilder.withSolutionId(solutionId);
        var requestAccessControl = requestAccessControlBuilder.build();
        return hasAccess(accessControlFields, requestAccessControl, clientSchemaManager, isUpdate);
    }

    private Pair<DataAccessControl, Schema> prepareDataAccessControl(Map<String, Object> accessControlFields,
                                                                     ClientSchemaManager clientSchemaManager)
            throws Exception {
        DataAccessControl.Builder dataAccessControlBuilder;
        Schema schema = null;
        // case for unmodeled object/record
        if (accessControlFields.get(SCHEMA_ID) == null) {
            dataAccessControlBuilder = DataAccessControl.builder(accessControlFields.get(OWNER_ID).toString());
        } else {
            int schemaVersion = Integer.parseInt(accessControlFields.get(SCHEMA_VERSION).toString());
            dataAccessControlBuilder =
                    DataAccessControl.builder(accessControlFields.get(OWNER_ID).toString(),
                            accessControlFields.get(SCHEMA_ID).toString());
            schema = clientSchemaManager.getSchema(accessControlFields.get(SCHEMA_ID).toString(),
                    schemaVersion).isEmpty() ? null :
                    clientSchemaManager.getSchema(accessControlFields.get(SCHEMA_ID).toString(),
                    schemaVersion).get();
        }

        if (accessControlFields.get(PARTNER_NETWORK_NODE_ID) != null) {
            dataAccessControlBuilder.withPartnerNetworkNodeId(accessControlFields.get(PARTNER_NETWORK_NODE_ID)
                    .toString());
        }
        
        if (accessControlFields.get(PARTNER_NETWORK_NODE_IDS) != null) {
            try {
                List<String> partnerIdsList = Json.IMPL
                        .getMapper()
                        .readValue((String) accessControlFields
                                        .get(PARTNER_NETWORK_NODE_IDS), new TypeReference<>() {});
                dataAccessControlBuilder.withPartnerNetworkNodeIds(new HashSet<>(partnerIdsList));
            } catch (Exception ex) {
                contextLogger.error("Encountered exception when reading "
                        + PARTNER_NETWORK_NODE_IDS
                        + " from metadata for access control", ex);
                throw new BadRequestException("Unable to perform access control check on "
                        + PARTNER_NETWORK_NODE_IDS, ex);
            }
        }
        
        if (accessControlFields.get(PROCESS_NETWORK_ID) != null) {
            dataAccessControlBuilder.withProcessNetworkId(accessControlFields.get(PROCESS_NETWORK_ID).toString());
        }

        String subTypeFromPayload = Optional.of(accessControlFields)
                .map(fields -> fields.get(SUBTYPE))
                .map(Object::toString)
                .orElse(null);
        String solutionId = Optional.of(accessControlFields)
                .map(fields -> fields.get(SOLUTION_ID))
                .map(Object::toString)
                .orElse(null);

        dataAccessControlBuilder.withSubType(subTypeFromPayload);
        dataAccessControlBuilder.withSolutionId(solutionId);

        return Pair.of(dataAccessControlBuilder.build(), schema);
    }

    private String logObjectContent(ObjectWriter ow, Object object) {
        try {
            return String.format("S3AccessControl: %s: %s",
                    object.getClass().getSimpleName(), ow.writeValueAsString(object));
        } catch (JsonProcessingException e) {
            return String.format("Failed to print %s: %s",
                    object.getClass().getSimpleName(), e.getMessage());
        }
    }

}
