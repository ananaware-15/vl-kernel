package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.util.DbUtils;
import io.reactivex.Completable;
import org.apache.commons.lang3.StringUtils;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Calendar;
import java.util.TimeZone;

/**
 * Collection of utility methods specific to Worldview
 */
public class WvUtils {
    public static final String SCHEMA_ID_FIELD = "schemaId";
    public static final String ID_FIELD = "id";
    public static final String EMPTY_STRING = "";
    public static final String QUERY_SCOPE_SCHEMA_ID = "system:tldbQueryScope";
    public static final String SUBTYPE = "subType";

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
     * This method validates if the timestamp value is of Long type
     * @param fromDocumentCreationUTCTimestampInMS  fromDocumentCreationUTCTimestampInMS
     * @param toDocumentCreationUTCTimestampInMS toDocumentCreationUTCTimestampInMS
     * @return Completable completable
     */
    public static Completable validateCreationTimeRange(Object fromDocumentCreationUTCTimestampInMS,
                                                        Object toDocumentCreationUTCTimestampInMS) {
        if (fromDocumentCreationUTCTimestampInMS instanceof Long
                && toDocumentCreationUTCTimestampInMS instanceof Long) {
            return Completable.complete();
        }

        return Completable.error(new BadRequestException("Search failed: documentCreationUTCTimestampInMS"
                + " must be passed with valid 'UTC timestamp' format of Long type"));
    }

    /**
     * Converts the timestamp to ZonedDateTime
     *
     * @param timestamp timestamp
     * @return ZonedDateTime zonedDateTime
     */
    public static ZonedDateTime convertUTCTimestampToZonedDateTime(Long timestamp) {
        Instant instant = Instant.ofEpochMilli(timestamp);
        return ZonedDateTime.ofInstant(instant, ZoneId.of("UTC"));
    }

    /**
     * Truncates the time part of a timestamp to midnight (00:00:00.000) in UTC.
     *
     * @param timestamp The timestamp to truncate.
     * @return The truncated timestamp at midnight in UTC.
     */
    public static long truncateTime(long timestamp) {
        Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
        calendar.setTimeInMillis(timestamp);
        calendar.set(Calendar.HOUR_OF_DAY, 0);
        calendar.set(Calendar.MINUTE, 0);
        calendar.set(Calendar.SECOND, 0);
        calendar.set(Calendar.MILLISECOND, 0);
        return calendar.getTimeInMillis();
    }
}
