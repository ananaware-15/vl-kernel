package com.tracelink.dnp.sdk.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.util.json.JsonAttributes;
import com.tracelink.wv.utils.pipeline.businessRule.BusinessRuleValidatorManager;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.util.json.JsonUtils;

import java.util.ArrayList;
import java.util.List;

public class ProcessChainUtils {

    public static final String DATAMESH_FACT_MESSAGE_TYPE = "datamesh-pipeline-manager:datamesh-fact-messageType";

    private static ObjectMapper objectMapper = new ObjectMapper();

    /**
     * extract schemaId from TLDB request payload
     *
     * @param jsonNode jsonNode of TLDB request payload
     * @return schemaId
     */
    public static Try<String> extractSchemaId(JsonNode jsonNode) {
        return Try.of(() -> {
            JsonNode node = jsonNode.get(JsonAttributes.SCHEMA_ID);
            if (node != null) {
                return jsonNode.get(JsonAttributes.SCHEMA_ID).asText();
            }
            return null;
        });
    }

    public static Try<String> extractSchemaId(JsonObject jsonObject) throws Exception {
        return extractSchemaId(convertToJsonNodeFromJsonObject(jsonObject));
    }

    /**
     * extract schemaVersion from TLDB request payload
     *
     * @param jsonNode jsonNode of TLDB request payload
     * @return id
     */
    public static Try<Integer> extractSchemaVersion(JsonNode jsonNode) {
        return Try.of(() -> {
            JsonNode idNode = jsonNode.get(JsonAttributes.SCHEMA_VERSION);
            if (idNode != null) {
                return jsonNode.get(JsonAttributes.SCHEMA_VERSION).asInt();
            }
            return 0;
        });
    }

    public static Try<Integer> extractSchemaVersion(JsonObject jsonObject) throws Exception {
        return extractDataVersion(convertToJsonNodeFromJsonObject(jsonObject));
    }

    /**
     * extract objectType from TLDB request payload
     *
     * @param jsonNode jsonNode of TLDB request payload
     * @return id
     */
    public static Try<String> extractObjectType(JsonNode jsonNode) {
        return Try.of(() -> {
            JsonNode idNode = jsonNode.get(JsonAttributes.OBJECT_TYPE);
            if (idNode != null) {
                return jsonNode.get(JsonAttributes.OBJECT_TYPE).asText();
            }
            return null;
        });
    }

    public static Try<String> extractObjectType(JsonObject jsonObject) throws Exception {
        return extractObjectType(convertToJsonNodeFromJsonObject(jsonObject));
    }

    /**
     * extract dataVersion from TLDB request payload
     *
     * @param jsonNode jsonNode of TLDB request payload
     * @return id
     */
    public static Try<Integer> extractDataVersion(JsonNode jsonNode) {
        return Try.of(() -> {
            JsonNode idNode = jsonNode.get(JsonAttributes.DATA_VERSION);
            if (idNode != null) {
                return jsonNode.get(JsonAttributes.DATA_VERSION).asInt();
            }
            return 0;
        });
    }

    public static Try<Integer> extractDataVersion(JsonObject jsonObject) throws Exception {
        return extractDataVersion(convertToJsonNodeFromJsonObject(jsonObject));
    }

    /**
     * extract id from TLDB request payload
     *
     * @param jsonNode jsonNode of TLDB request payload
     * @return id
     */
    public static Try<String> extractId(JsonNode jsonNode) {
        return Try.of(() -> {
            JsonNode idNode = jsonNode.get(JsonAttributes.ID);
            if (idNode != null) {
                return jsonNode.get(JsonAttributes.ID).asText();
            }
            return null;
        });
    }

    public static Try<String> extractId(JsonObject jsonObject) throws Exception {
        return extractId(convertToJsonNodeFromJsonObject(jsonObject));
    }

    /**
     * if DeltaCalculation is needed
     *
     * @param businessRuleValidatorManager businessRuleValidatorManager
     * @param dataModel                    dataModel
     * @return if DeltaCalculation is needed or not
     */
    public static boolean isDeltaCalculationNeeded(BusinessRuleValidatorManager businessRuleValidatorManager,
                                                   JsonNode dataModel) {
        return businessRuleValidatorManager != null || getDataMeshFact(dataModel);
    }

    public static boolean isDeltaCalculationNeeded(BusinessRuleValidatorManager businessRuleValidatorManager,
                                                   JsonObject dataModel) throws Exception {
        return businessRuleValidatorManager != null || getDataMeshFact(convertToJsonNodeFromJsonObject(dataModel));
    }

    /**
     * get isDataMeshFact from data model
     *
     * @param jsonNode data model
     * @return isDataMeshFact field
     */
    public static boolean getDataMeshFact(JsonNode jsonNode) {
        if (jsonNode != null) {
            JsonNode dataNode = jsonNode.get("data");
            if (dataNode != null) {
                JsonNode dataMeshNode = dataNode.get("dataMesh");
                if (dataMeshNode != null) {
                    return dataMeshNode.get("isDataMeshFact").asBoolean();
                }
            }
        }
        return false;
    }

    public static boolean getDataMeshFact(JsonObject jsonObject) throws Exception {
        return getDataMeshFact(convertToJsonNodeFromJsonObject(jsonObject));
    }

    /**
     * extract data section of TLDB data payload
     *
     * @param jsonNode jsonNode of TLDB data payload
     * @return data section of payload
     * @throws Exception if data field is missing
     */
    public static JsonNode getDataNode(JsonNode jsonNode) throws Exception {
        // have docSlice means, data is from TLDB, otherwise, it is from request
        if (jsonNode.get("docSlice") != null) {
            JsonNode docNode = jsonNode.get("docSlice");
            JsonNode dataNode = docNode.get("data");
            JsonNode node = convertToJsonNode(dataNode.asText());
            return node == null ? null : node.get("data");
        } else {
            return jsonNode.get("data");
        }
    }

    public static JsonNode getDataNode(JsonObject jsonObject) throws Exception {
        return getDataNode(convertToJsonNodeFromJsonObject(jsonObject));
    }

    // Utils

    /**
     * create empty jsonNode
     *
     * @return empty jsonNode
     */
    public static JsonNode createEmptyNode() {
        ObjectMapper objectMapper = new ObjectMapper();
        return objectMapper.createObjectNode();
    }

    /**
     * create a new PipelineRequestContextPack
     *
     * @param contextLogger contextLogger
     * @return PipelineRequestContextPack
     */
    public static PipelineRequestContextPack createPipelineRequestContextPack(ContextLogger contextLogger) {
        PipelineRequestContextPack pipelineRequestContextPack = new PipelineRequestContextPack();
        pipelineRequestContextPack.setContextLogger(contextLogger);
        pipelineRequestContextPack.setPipelineRequestContextList(new ArrayList<>());
        return pipelineRequestContextPack;
    }

    /**
     * convert string to jsonNode
     *
     * @param jsonString jsonString
     * @return JsonNode
     * @throws Exception if unable to convert
     */
    public static JsonNode convertToJsonNode(String jsonString) throws Exception {
        return JsonUtils.fromString(jsonString);
    }

    /**
     * convert list of strings to jsonNode
     *
     * @param jsonStrings list of strings
     * @return list of JsonNode
     * @throws Exception if unable to convert
     */
    public static List<JsonNode> convertToJsonNode(List<String> jsonStrings) throws Exception {
        List<JsonNode> jsonNodes = new ArrayList<>();
        for (String jsonString : jsonStrings) {
            jsonNodes.add(JsonUtils.fromString(jsonString));
        }
        return jsonNodes;
    }

    /**
     * convert jsonObject to jsonNode
     *
     * @param jsonObject jsonObject
     * @return JsonNode
     * @throws Exception if unable to convert
     */
    public static JsonNode convertToJsonNodeFromJsonObject(JsonObject jsonObject) throws Exception {
        return convertToJsonNode(jsonObject.toString());
    }

    /**
     * convert list of jsonObjects to jsonNode
     *
     * @param jsonObjects list of jsonObjects
     * @return list of JsonNode
     * @throws Exception if unable to convert
     */
    public static List<JsonNode> convertToJsonNodeFromJsonObjects(List<JsonObject> jsonObjects) throws Exception {
        List<JsonNode> jsonNodes = new ArrayList<>();
        for (JsonObject jsonObject : jsonObjects) {
            jsonNodes.add(convertToJsonNodeFromJsonObject(jsonObject));
        }
        return jsonNodes;
    }

}
