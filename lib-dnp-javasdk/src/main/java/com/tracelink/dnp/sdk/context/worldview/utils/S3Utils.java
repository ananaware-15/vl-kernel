package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.sdk.utils.CaseUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToGetRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToPutRequest;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import io.reactivex.Maybe;
import io.reactivex.Single;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.net.URISyntaxException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import software.amazon.awssdk.awscore.presigner.PresignedRequest;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;

import static com.tracelink.dnp.sdk.context.worldview.BaseS3Client.SCHEMA_PREFIX;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.CONTEXTUAL_OWNER_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.CREATED_BY_USER_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.CREATED_BY_AGENT_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.CREATION_DATE_TIME;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.DATA_NODE;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.DATA_VERSION;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.INTERNALLY_POPULATED_METADATA_FIELDS;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.LAST_UPDATED_BY_USER_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.LAST_UPDATED_BY_AGENT_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.LAST_UPDATED_DATE_TIME;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.OWNER_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PARTNER_NETWORK_NODE_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PARTNER_NETWORK_NODE_IDS;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PROCESS_NETWORK_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_VERSION;
import static com.tracelink.dnp.sdk.context.worldview.BaseS3Client.CURRENT_BASE_STATE;
import static com.tracelink.dnp.sdk.context.worldview.BaseS3Client.CURRENT_SUB_STATE;
import static com.tracelink.dnp.sdk.context.worldview.BaseS3Client.CURRENT_STATE;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.ID;
import static org.apache.commons.lang3.StringUtils.isEmpty;

/**
 * Shared S3 Client logic
 * Created by jlamendola on 04Jun2024
 */
public class S3Utils {
    protected static ObjectMapper objectMapper = Json.IMPL.getMapper();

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
        return constructJsonObjectInternal(contextLogger, convertMetadataKeysToCamelCase(metadata),
                getObjectResponse.asUtf8String());
    }

    /**
     * This function is used to set default identifier in JsonObject.
     * @param jsonObject JsonObject
     * @param s3TypeEnum s3TypeEnum
     * @param keyRelative keyRelative
     */
    public static void generateDefaultIdIfIdNotPresent(JsonObject jsonObject,
                                                       S3TypeEnum s3TypeEnum,
                                                       String keyRelative) {
        if (!jsonObject.containsKey(ID) || isEmpty(jsonObject.getString(ID))) {
            jsonObject.put(ID, s3TypeEnum + "#" + keyRelative);
        }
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
                case PARTNER_NETWORK_NODE_IDS:
                case CURRENT_STATE:
                case PROCESS_NETWORK_ID: {
                    // do not add PARTNER_NETWORK_NODE_ID, PARTNER_NETWORK_NODE_IDs,
                    // PROCESS_NETWORK_ID and CURRENT_STATE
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
            if (jsonFromStore.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).containsKey("errorMessage")) {
                jsonObject.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                        .put("errorMessage", jsonFromStore.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                                .getString("errorMessage"));
            }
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

    /**
     * Pulls metadata map from json to save.
     *
     * @param jsonObject Object data
     * @return Map of metadata
     */
    public static Map<String, String> extractMetadataFromJsonObject(JsonObject jsonObject) {
        Map<String, String> metadata = new HashMap<>();
        jsonObject.getMap().keySet().forEach(key -> {
            if (key.equals(JsonAttributes.DATA)) {
                // try to search for partnerNodeId in "data" element
                var dataNode = jsonObject.getJsonObject(JsonAttributes.DATA);
                if (dataNode != null) {
                    String partnerNodeId = dataNode.getString(PARTNER_NETWORK_NODE_ID);
                    // if found, add it to metadata
                    if (!(StringUtils.isEmpty(partnerNodeId)
                            && StringUtils.isBlank(partnerNodeId))) {
                        metadata.put(PARTNER_NETWORK_NODE_ID, partnerNodeId);
                    }

                    JsonArray partnerNetworkNodeIds = dataNode.getJsonArray(PARTNER_NETWORK_NODE_IDS);
                    if (partnerNetworkNodeIds != null
                            && !partnerNetworkNodeIds.getList().isEmpty()) {
                        try {
                            String fkPartnerNodeIds = Json.IMPL.getMapper()
                                    .writeValueAsString(partnerNetworkNodeIds.getList());
                            metadata.put(PARTNER_NETWORK_NODE_IDS, fkPartnerNodeIds);
                        } catch (JsonProcessingException e) {
                            throw new RuntimeException(e);
                        }
                    }
                }
            } else if (!INTERNALLY_POPULATED_METADATA_FIELDS.contains(key)) {
                // add to metadata if it is not supposed to be populated internally
                // prefix with "schema-" to differentiate from system-defined metadata
                metadata.put(SCHEMA_PREFIX + key, String.valueOf(jsonObject.getMap().get(key)));
            }
        });
        return metadata;
    }

    /***
     * This method will remove fkPartnerNetworkNodeId/fkPartnerNetworkNodeIds
     * if the schema doesn't contain the above 2 fields respectively.
     * @param metadata metadata to be persisted to s3.
     * @param schema schema fetched from client schema manager.
     * @return filtered metadata.
     */
    public static Map<String, String> filterPartnerNetworkFieldsFromMetadata(Map<String, String> metadata,
                                                                             Schema schema) {
        if (schema.getDataNode().get("properties") != null
                && schema.getDataNode().get("properties").get(PARTNER_NETWORK_NODE_ID) == null) {
            if (metadata.containsKey(PARTNER_NETWORK_NODE_ID)) {
                metadata.remove(PARTNER_NETWORK_NODE_ID);
            }
        }
        if (schema.getDataNode().get("properties") != null
                && schema.getDataNode().get("properties").get(PARTNER_NETWORK_NODE_IDS) == null) {
            if (metadata.containsKey(PARTNER_NETWORK_NODE_IDS)) {
                metadata.remove(PARTNER_NETWORK_NODE_IDS);
            }
        }
        return metadata;
    }

    /**
     * This function transforms metadata for aws s3
     *
     * @param contextLogger                  Logger
     * @param metadata                       metadata that needs to be transformed
     * @param processNetworkIdExistsInSchema whether processNetworkId is in schema
     * @param currentStateExistsInSchema     whether currentState is in schema
     * @param isModifiedByAgent              whether object is created/updated by agent
     * @param jsonObject                     original jsonObject from
     * @param objectFromStore                jsonObject from aws3
     * @param update                         whether this operation is an update
     * @param keyRelative                    relative key of aws s3 bucket
     * @param ownerId                        Owner for bucket
     * @param contextualOwner                owner performing operation
     * @param processNetworkId               process network for caller
     * @param userId                         user of caller
     * @param agentId                        agent of caller
     * @return transformed metadata
     * @throws Exception if access to aws s3 object is denied
     */
    public static Map<String, String> transformMetadata(
            ContextLogger contextLogger, Map<String, String> metadata, AtomicBoolean processNetworkIdExistsInSchema,
            AtomicBoolean currentStateExistsInSchema, AtomicBoolean isModifiedByAgent, JsonObject jsonObject,
            JsonObject objectFromStore, boolean update, String keyRelative, String ownerId, String contextualOwner,
            String processNetworkId, String userId, String agentId) {
        contextLogger.debug("PutS3ModeldObject: transformMetadata metadata: {}, "
                        + "processNetworkIdExistsInSchema: {}, "
                        + "jsonObject: {}, objectFromStore: {}, "
                        + "update: {}, keyRelative: {}",
                metadata, processNetworkIdExistsInSchema, jsonObject, objectFromStore,
                update, keyRelative);
        // put ownerId
        putIntoMetadataAndJsonObject(metadata, jsonObject, Pair.of(OWNER_ID, ownerId));
        // put contextualOwnerId
        if (StringUtils.isNotEmpty(contextualOwner)) {
            putIntoMetadataAndJsonObject(metadata, jsonObject,
                    Pair.of(CONTEXTUAL_OWNER_ID, contextualOwner));
        }
        // put processNetworkId in metadata and also overwrite it in jsonObject
        if (processNetworkIdExistsInSchema.get() && processNetworkId != null) {
            metadata.put(PROCESS_NETWORK_ID, processNetworkId);
            JsonObject dataNodeWithProcessNetworkId = jsonObject
                    .getJsonObject(JsonAttributes.DATA);
            dataNodeWithProcessNetworkId.put(PROCESS_NETWORK_ID, processNetworkId);
            jsonObject.put(JsonAttributes.DATA, dataNodeWithProcessNetworkId);
        }

        // put createdByUserId, lastUpdatedByUserId, createdByAgentId,
        // lastUpdatedByAgentId, creationDateTime and lastUpdatedDateTime
        if (update) {
            putIntoMetadataAndJsonObject(metadata, jsonObject,
                    Pair.of(CREATED_BY_USER_ID, objectFromStore
                            .getString(CREATED_BY_USER_ID, "")),
                    Pair.of(LAST_UPDATED_BY_USER_ID, objectFromStore
                            .getString(CREATED_BY_USER_ID, "")));
            if (objectFromStore.containsKey(CREATION_DATE_TIME)) {
                putIntoMetadataAndJsonObject(metadata, jsonObject, Pair.of(CREATION_DATE_TIME,
                        objectFromStore.getLong(CREATION_DATE_TIME)));
            }
            putIntoMetadataAndJsonObject(metadata, jsonObject,
                    Pair.of(LAST_UPDATED_DATE_TIME, DnpUtils.utcNow()));

            if (isModifiedByAgent.get()) {
                putIntoMetadataAndJsonObject(metadata, jsonObject,
                        Pair.of(CREATED_BY_AGENT_ID, objectFromStore
                                .getString(CREATED_BY_AGENT_ID, "")),
                        Pair.of(LAST_UPDATED_BY_AGENT_ID, objectFromStore
                                .getString(CREATED_BY_AGENT_ID, "")));
            }
        } else {
            var currentTime = DnpUtils.utcNow();
            putIntoMetadataAndJsonObject(metadata, jsonObject,
                    Pair.of(CREATED_BY_USER_ID, userId),
                    Pair.of(CREATION_DATE_TIME, currentTime));
            putIntoMetadataAndJsonObject(metadata, jsonObject,
                    Pair.of(LAST_UPDATED_BY_USER_ID, userId),
                    Pair.of(LAST_UPDATED_DATE_TIME, currentTime));

            if (isModifiedByAgent.get()) {
                putIntoMetadataAndJsonObject(metadata, jsonObject,
                        Pair.of(CREATED_BY_AGENT_ID, agentId),
                        Pair.of(LAST_UPDATED_BY_AGENT_ID, agentId));
            }
        }
        populateCurrentState(currentStateExistsInSchema, jsonObject, metadata);

        return Utils.convertMetadataKeysToSnakeCase(metadata);
    }

    /**
     * Populate the value for currentState based on the value of currentBaseState
     * and/or currentSubState
     *
     * @param currentStateExistsInSchema flag to show if currentState field exists or not
     * @param jsonObject json payload
     * @param metadata S3 metadata
     */
    public static void populateCurrentState(AtomicBoolean currentStateExistsInSchema,
                                            JsonObject jsonObject,
                                            Map<String, String> metadata) {

        var currentBaseState = jsonObject.getString(CURRENT_BASE_STATE);
        var currentSubState = jsonObject.getString(CURRENT_SUB_STATE);
        String currentState = null;

        if (StringUtils.isNotEmpty(currentBaseState)) {
            currentState = currentBaseState;
        }

        if (StringUtils.isNotEmpty(currentSubState)) {
            currentState = currentSubState;
        }

        if (currentStateExistsInSchema.get() && currentState != null) {
            JsonObject dataNode = jsonObject
                    .getJsonObject(JsonAttributes.DATA);
            dataNode.put(CURRENT_STATE, currentState);
            jsonObject.put(JsonAttributes.DATA, dataNode);
            metadata.put(CURRENT_STATE, currentState);
        }
    }

    /**
     * Put into same key and value into jsonObject and Metadata.
     *
     * @param metaData   metadata of jsonObject
     * @param jsonObject jsonObject to be inserted in aws s3
     * @param pairs      Pairs of key and value
     */
    private static void putIntoMetadataAndJsonObject(
            Map<String, String> metaData, JsonObject jsonObject,
            Pair<String, Object>... pairs) {
        for (Pair<String, Object> pair : pairs) {
            metaData.put(pair.getLeft(), pair.getRight().toString());
            jsonObject.put(pair.getLeft(), pair.getRight());
        }
    }

    /**
     * This function retrieves an error code based on the provided HTTP status code.
     *
     * @param statusCode The HTTP status code for which the corresponding error code is needed.
     * @return A string representing the error code corresponding to the provided HTTP status code.
     *         If the status code is not recognized, the function returns "Unknown".
     */
    public static String getErrorCode(Integer statusCode) {
        String errorCode;
        switch (statusCode) {
            case 500:
                errorCode = "InternalServerError";
                break;
            case 501:
                errorCode = "NotImplemented";
                break;
            case 502:
                errorCode = "BadGateway";
                break;
            case 503:
                errorCode = "SlowDown";
                break;
            case 504:
                errorCode = "GatewayTimeout";
                break;
            case 505:
                errorCode = "HTTPVersionNotSupported";
                break;
            default:
                errorCode = "Unknown";
                break;
        }
        return errorCode;
    }

    public enum Direction {
        PUT,
        GET,
        PUT_AND_ENCRYPT
    }

    /***
     * Utility function to get a presigned url for either GET or PUT
     * @param context DnpContextRx
     * @param bucket S3TTypeEnum
     * @param relativeKey application-relative path
     * @param direction PUT|GET
     * @param expirationInMinutes expiration time for pre-signed URL
     * @return Single string representation of the URL
     */
    public static Single<String> getPresignedUrl(DnpContextRx context, S3TypeEnum bucket,
                                                 String relativeKey, Direction direction, int expirationInMinutes) {

        Single<String> request;

        if (Direction.PUT.equals(direction)) {
            request = Try.of(() -> S3PresignedToPutRequest.builder()
                            .withS3Type(bucket)
                            .withKeyRelative(relativeKey)
                            .withSignatureValidityInMins(expirationInMinutes)
                            .build())
                    .toSingle()
                    .cast(S3PresignedRequest.class)
                    .flatMap(req -> context.worldview().s3().generatePresignedUrl(req));
        } else if (Direction.PUT_AND_ENCRYPT.equals(direction)) {
            request = Try.of(() -> S3PresignedToPutRequest.builder()
                            .withS3Type(bucket)
                            .withKeyRelative(relativeKey)
                            .withSignatureValidityInMins(expirationInMinutes)
                            .build())
                    .toSingle()
                    .cast(S3PresignedRequest.class)
                    .flatMap(req -> context.worldview().s3().generatePresignedUrlV2(req));
        } else {
            request = Try.of(() -> S3PresignedToGetRequest.builder()
                            .withS3Type(bucket)
                            .withKeyRelative(relativeKey)
                            .withSignatureValidityInMins(expirationInMinutes)
                            .build())
                    .toSingle()
                    .cast(S3PresignedRequest.class)
                    .flatMap(req -> context.worldview().s3().generatePresignedUrlV2(req));

        }
        return request
                .doOnError(ex -> context.log().error("Error getting S3 URL for {}//{} {}",
                        bucket.name(),
                        relativeKey,
                        ex.getMessage()));
    }

    /**
     * Returns a Map of object tags for a given S3 object
     *
     * @param context     DnpContextRx
     * @param typeEnum    bucket identifier
     * @param relativeKey key relative to the application
     * @return map of key/value pairs
     */

    public static Single<Map<String, String>> getObjectTags(DnpContextRx context,
                                                            S3TypeEnum typeEnum, String relativeKey) {
        return context.worldview().s3().getTags(typeEnum, relativeKey)
                .switchIfEmpty(Maybe.defer(() -> {
                    String errMsg = String.format("Failed to get tags for %s//%s", typeEnum, relativeKey);
                    return Maybe.error(new NotFoundException(errMsg));
                }))
                .toSingle();
    }

    /***
     * Get the content size from the S3 object
     * @param context DnpContextRx
     * @param type S3Bucket enumeration
     * @param relativeKey path from application's area
     * @return Single of Long
     */
    public static Single<Long> getObjectSize(DnpContextRx context, S3TypeEnum type, String relativeKey) {
        return context.worldview().s3().headObject(type, relativeKey)
                .toSingle()
                .doOnError(ex -> context.log().error("Could not get headObject from S3 object {}/{}: {}",
                        type, relativeKey, ex.getMessage()))
                .map(HeadObjectResponse::contentLength);
    }

    /**
     * Converts a JSON object to its string representation.
     *
     * @param jsonNode The object to be converted to a JSON string. This can be any
     *                 object that the ObjectMapper can serialize to JSON.
     * @return A string representation of the input object in JSON format.
     * @throws RuntimeException If there's an error during the JSON processing,
     *                          wrapping the original JsonProcessingException.
     */
    public static String getStringifiedJson(Object jsonNode) {
        try {
            return objectMapper.writeValueAsString(jsonNode);
        } catch (JsonProcessingException e) {
            throw new InternalException("Failed to parse json " + jsonNode, e);
        }
    }

    /**
     * Returns the URI string representation of the URL contained in the given presigned request.
     *
     * @param presignedRequest the presigned request whose URL will be converted to a URI string
     * @return the URI string for the presigned request URL
     * @throws URISyntaxException if the URL cannot be converted to a valid URI
     */
    public static String getURIString(PresignedRequest presignedRequest) throws URISyntaxException {
        return presignedRequest.url().toURI().toString();
    }
}
