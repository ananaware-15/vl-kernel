package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.util.DbUtils;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;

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
     * @param timestamp  timestamp
     * @param fieldName fieldName
     * @return Long value
     */
    public static Single<Long> validateAndReturnValueIfTimestampLong(Object timestamp, String fieldName) {

        return Single.fromCallable(() -> timestamp instanceof Long)
                .flatMap(isLong -> {
                    if (isLong) {
                        return Single.just((Long) timestamp);
                    } else {
                        return Single.error(new BadRequestException("Search failed: " + fieldName
                                + " must be passed with valid 'UTC timestamp' format of Long type"));
                    }
                })
                .onErrorResumeNext(error -> Single.error(new BadRequestException("Search failed: " + fieldName
                        + " must be passed with valid 'UTC timestamp' format of Long type")));

    }

    /**
     * Converts the timestamp to ZonedDateTime and validated it against format dd/MM/yyyy HH:mm:ss.SSS
     *
     * @param timestamp timestamp
     * @param fieldName date field name to display in case of error
     * @return ZonedDateTime zonedDateTime
     */
    public static Single<ZonedDateTime> convertAndValidateUTCTimestamp(Long timestamp, String fieldName) {
        return Single.fromCallable(() -> {
            Instant instant = Instant.ofEpochMilli(timestamp);
            return ZonedDateTime.ofInstant(instant, ZoneId.of("UTC"));
        }).onErrorResumeNext(error ->
                Single.error(new BadRequestException(fieldName + " must be "
                        + "passed with valid 'UTC timestamp' format in Long Type")));
    }

}
