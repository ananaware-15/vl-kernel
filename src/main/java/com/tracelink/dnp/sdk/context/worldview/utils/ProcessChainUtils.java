package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.util.Guid;
import com.tracelink.wv.common.util.json.JsonAttributes;
import com.tracelink.wv.utils.pipeline.businessRule.BusinessRuleValidatorManager;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.util.json.JsonUtils;

import java.util.ArrayList;
import java.util.List;

public class ProcessChainUtils {
// to fail fact gen, remove ":v1", will revert back once test is done
// public static final String DATAMESH_FACT_MESSAGE_TYPE = "datamesh-pipeline-manager:datamesh-fact-messageType:v1";
    public static final String DATAMESH_FACT_MESSAGE_TYPE = "datamesh-pipeline-manager:datamesh-fact-messageType";

    /**
     * extract schemaId from TLDB request payload
     * @param jsonNode jsonNode of TLDB request payload
     * @return schemaId
     */
    public static String extractSchemaId(JsonNode jsonNode) {
        return Try.of(() -> {
            JsonNode node = jsonNode.get(JsonAttributes.SCHEMA_ID);
            if (node != null) {
                return jsonNode.get(JsonAttributes.SCHEMA_ID).asText();
            }
            return null;
        }).getOrElseGet(ex -> null);
    }

    /**
     * extract schema version from TLDB request payload, if nothing found, then return -1
     * @param jsonNode jsonNode of TLDB request payload
     * @return schemaId
     */
    public static int extractSchemaVersion(JsonNode jsonNode) {
        return Try.of(() -> {
            JsonNode node = jsonNode.get(JsonAttributes.SCHEMA_VERSION);
            if (node != null && node.isInt()) {
                return jsonNode.get(JsonAttributes.SCHEMA_VERSION).asInt();
            }
            return -1;
        }).getOrElseGet(ex -> -1);
    }

    /**
     * extract id from TLDB request payload
     * @param jsonNode jsonNode of TLDB request payload
     * @return id
     */
    public static String extractId(JsonNode jsonNode) {
        return Try.of(() -> {
            JsonNode idNode = jsonNode.get(JsonAttributes.ID);
            if (idNode != null) {
                return jsonNode.get(JsonAttributes.ID).asText();
            } else {
                String id = Guid.type1();
                ObjectNode objectNode = (ObjectNode) jsonNode;
                objectNode.put(JsonAttributes.ID, id);
                return id;
            }
        }).getOrElseGet(ex -> null);
    }

    /**
     * create empty jsonNode
     * @return empty jsonNode
     */
    public static JsonNode createEmptyNode() {
        ObjectMapper objectMapper = new ObjectMapper();
        return objectMapper.createObjectNode();
    }

    /**
     * create a new PipelineRequestContextPack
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
     * if DeltaCalculation is needed
     * @param businessRuleValidatorManager businessRuleValidatorManager
     * @param dataModel dataModel
     * @return if DeltaCalculation is needed or not
     */
    public static boolean isDeltaCalculationNeeded(BusinessRuleValidatorManager businessRuleValidatorManager,
                                                   JsonNode dataModel) {
        return businessRuleValidatorManager != null || getDataMeshFact(dataModel);
    }

    /**
     * convert string to jsonNode
     * @param jsonString jsonString
     * @return JsonNode
     * @throws Exception if unable to convert
     */
    public static JsonNode convertToJsonNode(String jsonString) throws Exception {
        return JsonUtils.fromString(jsonString);
    }

    /**
     * convert list of strings to jsonNode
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
        return convertToJsonNode(jsonObject == null ? "{}" : jsonObject.toString());
    }

    /**
     * get isDataMeshFact from data model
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

    /**
     * extract data section of TLDB data payload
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
}

