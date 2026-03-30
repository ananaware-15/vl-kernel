package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.DbUtils;

import com.tracelink.wv.utils.security.RequestAccessControl;
import io.reactivex.Completable;

import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.HashSet;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Collection of utility methods specific to Worldview
 */
public class WvUtils {
    public static final String SCHEMA_ID_FIELD = "schemaId";
    public static final String ID_FIELD = "id";
    public static final String EMPTY_STRING = "";
    public static final String QUERY_SCOPE_SCHEMA_ID = "system:tldbQueryScope";
    public static final String SUBTYPE = "subType";
    public static final long DEFAULT_MAX_PAYLOAD_SIZE_KB = 500000L;
    public static final long DEFAULT_WARN_PAYLOAD_SIZE_KB = 100L;
    public static final String LH_SECRET_SUBPATH = "starrocks";
    public static final String LH_ADMIN_USER = "sr_admin_user";
    public static final String LH_DML_USER = "sr_dml_user";
    public static final String LH_READ_ONLY_USER = "sr_readonly_user";

    /**
     * Given json representing an object, this method attempts to build the effective primary key
     * of the object. An effectivePk is created by concatenating schemaId + "#" + id.
     * If either schemaId or id is empty, an empty string is returned.
     * Returns the empty string if the json is not parsable.
     *
     * @param json object json
     * @return the effective key
     */
    public static String getEffectiveKey(String json) {
        Try<JsonObject> jsonObject = JsonObject.fromJson(json);
        if (jsonObject.isFailure()) {
            return "";
        }

        String schemaId = jsonObject.get().getString(SCHEMA_ID_FIELD,EMPTY_STRING);
        schemaId = StringUtils.trimToEmpty(schemaId);
        schemaId = DbUtils.removeSchemaVersionFromSchemaId(schemaId);
        String id = jsonObject.get().getString(ID_FIELD, EMPTY_STRING);
        id = StringUtils.trimToEmpty(id);
        if (StringUtils.isEmpty(schemaId) || StringUtils.isEmpty(id)) {
            return EMPTY_STRING;
        }
        return DbUtils.generatePrimaryKey(schemaId,id);
    }

    /**
     * Returns the subType field from jsonObject
     * @param jsonObject jsonObject
     * @return subType field
     */
    public static String getSubTypeFromJsonObject(JsonObject jsonObject) {
        if (jsonObject != null) {
            String subType = jsonObject.getString(SUBTYPE);
            if (StringUtils.isNotBlank(subType)) {
                return subType;
            }
        }
        return null;
    }

    /**
     * Converts the timestamp to ZonedDateTime
     *
     * @param timestamp timestamp
     * @return ZonedDateTime zonedDateTime
     */
    public static ZonedDateTime convertUTCTimestampToDateTime(Long timestamp) {
        Instant instant = Instant.ofEpochMilli(timestamp);
        return ZonedDateTime.ofInstant(instant, ZoneId.of("UTC"));
    }

    /**
     * Validates if from and to timestamp values are null
     * @param from from
     * @param to to
     * @return Completable
     */
    public static Completable validateIfDateRangeIsNotNull(Long from, Long to) {
        if (from == null || to == null) {
            return Completable.error(new BadRequestException("fromDocumentCreationUTCTimestampInMS and "
                    + "toDocumentCreationUTCTimestampInMS are required fields and must be provided "
                    + "with valid 'UTC timestamp' format of Long type"));
        }
        return Completable.complete();
    }

    /***
     * Fetches the process team memberships (if available) for the given process network id.
     * @param processNetworkId process network id.
     * @param tokenClient token client used to fetch.
     * @return Set of process team memberships for that PN.
     */
    public static Set<String> getProcessTeamMembershipsForPN(String processNetworkId,
                                                             TLAuthzTokenClient tokenClient) {
        return tokenClient.getProcessNetworkMemberships()
                .stream()
                .filter(pn -> pn.processNetworkId().equals(processNetworkId))
                .findFirst()
                .map(ProcessNetworkMembership::partnerNetworkNodeIds)
                .map(processTeamMemberships ->
                        processTeamMemberships.stream().collect(Collectors.toSet())).orElse(new HashSet<>());
    }

    /***
     * Fetches the process team memberships (if available) for the given ownerId-Application.
     * @param ownerId application ownerId.
     * @param application application name
     * @param tokenClient token client used to fetch.
     * @return Set of process team memberships for that Application-ownerId.
     */
    public static Set<String> getProcessTeamMembershipsForApp(String ownerId, String application,
                                                              TLAuthzTokenClient tokenClient) {
        return tokenClient.getApplicationMemberships()
                .stream()
                .filter(app -> app.applicationOwnerNetworkNodeId().equals(ownerId)
                        && app.applicationName().equals(application))
                .findFirst()
                .map(ApplicationMembership::partnerNetworkNodeIds)
                .map(processTeamMemberships ->
                        processTeamMemberships.stream().collect(Collectors.toSet())).orElse(new HashSet<>());
    }

    /***
     *
     * @param processNetworkId process network id
     * @param authzTokenClient authz token client
     * @param logger logger
     * @param requestAccessControlBuilder builder to populate the requestAccessControl field
     */
    public static void setProcessTeamMembershipsForPN(
            String processNetworkId, TLAuthzTokenClient authzTokenClient,
            ContextLogger logger, RequestAccessControl.Builder requestAccessControlBuilder) {
        Set<String> processTeamMemberships = WvUtils.getProcessTeamMembershipsForPN(processNetworkId,
                authzTokenClient);
        logger.debug("getProcessTeamMembershipsForPN : {}", processTeamMemberships);
        if (!processTeamMemberships.isEmpty()) {
            requestAccessControlBuilder.withProcessTeamMemberships(processTeamMemberships);
        }
    }

    /***
     *
     * @param ownerId application owner id
     * @param appName application name
     * @param authzTokenClient authz token client
     * @param logger logger
     * @param requestAccessControlBuilder builder to populate the requestAccessControl field
     */
    public static void setProcessTeamMembershipsForApp(
            String ownerId, String appName, TLAuthzTokenClient authzTokenClient,
            ContextLogger logger, RequestAccessControl.Builder requestAccessControlBuilder) {
        Set<String> processTeamMemberships = WvUtils.getProcessTeamMembershipsForApp(ownerId, appName,
                authzTokenClient);
        logger.debug("getProcessTeamMembershipsForApp : {}", processTeamMemberships);
        if (!processTeamMemberships.isEmpty()) {
            requestAccessControlBuilder.withPartnersByAppMemberships(processTeamMemberships);
        }
    }

    public static Single<String> getLakehouseUserDetails(String secretName, DnpContextRx dnpContextRx) {
        return dnpContextRx.secret().getGlobalSecret(LH_SECRET_SUBPATH, secretName);
    }

}
