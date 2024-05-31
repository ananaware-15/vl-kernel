package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.sdk.utils.CaseUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.util.DbUtils;
import com.tracelink.wv.common.util.json.JsonAttributes;

import io.reactivex.Completable;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import org.apache.commons.lang3.StringUtils;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Calendar;
import java.util.HashMap;
import java.util.Map;
import java.util.TimeZone;

import static com.tracelink.dnp.sdk.context.worldview.BaseS3Client.SCHEMA_PREFIX;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.CREATION_DATE_TIME;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.DATA_NODE;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.DATA_VERSION;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.LAST_UPDATED_DATE_TIME;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PARTNER_NETWORK_NODE_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PROCESS_NETWORK_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_VERSION;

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

    /**
     * Converts a response form S3 into a proper JsonObject.
     *
     * @param contextLogger     Logger
     * @param getObjectResponse data from S3
     * @return JsonObject format
     */
    public static JsonObject convertGetResponseToJsonObject(
            ContextLogger contextLogger, ResponseBytes<GetObjectResponse> getObjectResponse) {
        Map<String, String> metadata = getObjectResponse.response().metadata();
        // construct and return the json object (with metadata and data)
        JsonObject jsonObject = constructJsonObjectInternal(contextLogger, convertMetadataKeysToCamelCase(metadata),
                getObjectResponse.asUtf8String());
        return jsonObject;
    }

    /**
     * Construct jsonObject from metadata map and data json string
     * For metadata - filter out only those defined by schema (prefixed with "schema")
     * For data - convert the input jsonString to a JsonObject and add it to "data" element
     *
     * @param contextLogger Logger
     * @param metadata      metadata
     * @param jsonStr       data as json string
     * @return a json object
     */
    public static JsonObject constructJsonObjectInternal(
            ContextLogger contextLogger, Map<String, String> metadata, String jsonStr) {
        // construct the json object
        JsonObject jsonObject = new JsonObject();

        // add metadata
        metadata.keySet().forEach(key -> {
            // schema-defined attributes will have "schema" prefix, need to strip it off
            String valueAsString = metadata.get(key);
            key = key.startsWith(SCHEMA_PREFIX) ? key.substring(SCHEMA_PREFIX.length()) : key;
            switch (key) {
                case PARTNER_NETWORK_NODE_ID:
                case PROCESS_NETWORK_ID: {
                    // do not add PARTNER_NETWORK_NODE_ID and PROCESS_NETWORK_ID
                    // they are not part of standard metadata
                    break;
                }
                case SCHEMA_VERSION:
                case DATA_VERSION: {
                    // try converting to int
                    jsonObject.put(key, Try.of(() -> (Object) Integer.parseInt(valueAsString)).orElse(valueAsString));
                    break;
                }
                case CREATION_DATE_TIME:
                case LAST_UPDATED_DATE_TIME: {
                    // try converting to long
                    jsonObject.put(key, Try.of(() -> (Object) Long.parseLong(valueAsString)).orElse(valueAsString));
                    break;
                }
                default: {
                    jsonObject.put(key, valueAsString);
                    break;
                }
            }
        });
        var jsonFromStore = JsonObject.fromJson(jsonStr)
                .orElseThrow(e -> {
                    contextLogger.error("PutModeledS3Object: failed to convert S3 object to json");
                    throw new InternalException("Failed to convert S3 data to json", e);
                });
        if (jsonFromStore.containsKey(JsonAttributes.TRANSACTION_DETAILS)) {
            jsonObject.put(JsonAttributes.TRANSACTION_DETAILS,
                    jsonFromStore.getJsonObject(JsonAttributes.TRANSACTION_DETAILS));
        }
        if (jsonFromStore.containsKey(DATA_NODE) && jsonFromStore.containsKey(SCHEMA_ID)) {
            jsonObject.put(JsonAttributes.DATA, jsonFromStore.getJsonObject(DATA_NODE));
        } else {
            jsonObject.put(JsonAttributes.DATA, jsonFromStore);
        }
        return jsonObject;
    }

    /**
     * Convert metadata keys from snake_case to camelCase
     *
     * @param metadata metadata with keys in snake_case
     * @return metadata with keys in camelCase
     */
    public static Map<String, String> convertMetadataKeysToCamelCase(Map<String, String> metadata) {
        Map<String, String> result = new HashMap<>();
        metadata.keySet().forEach(key ->
                result.put(CaseUtils.snakeCaseToCamelCase(key), metadata.get(key)));
        return result;
    }
}
