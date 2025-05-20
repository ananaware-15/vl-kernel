package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.messages.MPFVersion;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBOperations;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TimedCache;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.Guid;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.rule.BusinessRuleValidatorManager;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.rule.FieldRuleValidatorManager;
import com.tracelink.wv.utils.util.json.JsonUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Collections;
import java.util.HashMap;
import java.util.Optional;

public class ProcessChainUtils {
    public static final String DATAMESH_FACT_MESSAGE_TYPE = "datamesh-pipeline-manager:datamesh-fact-messageType:v2";
    public static final String DATAMESH_FACT_MESSAGE_TYPE_SOURCE_FACT_PRESIGNED_URL =
            "datamesh-pipeline-manager:datamesh-fact-messageType-sourceFactPresignedUrl:v1";
    public static final String DATAMESH_FACT_MESSAGE_TYPE_SUB_TYPE =
            "datamesh-pipeline-manager:datamesh-fact-messageType-subType:v1";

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
     * Extracts subType from TLDB document
     *
     * @param jsonNode The JSON node of the TLDB document.
     * @return The subtype extracted from the given JSON node, or null if it could not be extracted.
     */
    public static String extractSubType(JsonNode jsonNode) {
        return Try.of(() -> {
            JsonNode node = jsonNode.get(JsonAttributes.SUB_TYPE);
            if (node != null && !node.isNull()) {
                return jsonNode.get(JsonAttributes.SUB_TYPE).asText();
            }
            return null;
        }).getOrElseGet(ex -> null);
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
     * @param fieldRuleValidatorManager fieldRuleValidatorManager
     * @param dataModel dataModel
     * @return if DeltaCalculation is needed or not
     */
    public static boolean isDeltaCalculationNeeded(BusinessRuleValidatorManager businessRuleValidatorManager,
                                                   FieldRuleValidatorManager fieldRuleValidatorManager,
                                                   JsonNode dataModel) {
        return fieldRuleValidatorManager != null || businessRuleValidatorManager != null || getDataMeshFact(dataModel);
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
     * To get isAudited flag from data model
     *
     * @param jsonNode data model
     * @return isAudited field
     */
    public static boolean isAudited(JsonNode jsonNode) {
        if (jsonNode != null) {
            JsonNode dataNode = jsonNode.get("data");
            if (dataNode != null) {
                JsonNode dataMeshNode = dataNode.get("dataMesh");
                if (dataMeshNode != null) {
                    return dataMeshNode.get("isAudited").asBoolean();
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

    /**
     * inject ownerId and id into payload if missing
     * removes sub state if empty string
     * @param json - json payload
     * @param ownerId - ownerId from request
     * @param contextLogger - logger
     * @return - modified json
     */
    public static String injectIdAndOwnerId(String json, String ownerId, ContextLogger contextLogger) {
        return Try.of(() -> {
            JsonNode jsonNode = convertToJsonNode(json);
            ObjectNode objectNode = (ObjectNode) jsonNode;
            if (ownerId != null) {
                objectNode.put(JsonAttributes.OWNER_ID, ownerId);
            } else {
                objectNode.remove(JsonAttributes.OWNER_ID);
            }

            JsonNode idNode = jsonNode.get(JsonAttributes.ID);
            if (idNode == null) {
                String id = Guid.type1();
                objectNode.put(JsonAttributes.ID, id);
            }

            if (objectNode.has(JsonAttributes.WORKFLOW_SUB_STATE)
                    && StringUtils.isEmpty(objectNode.get(JsonAttributes.WORKFLOW_SUB_STATE).textValue())) {
                objectNode.remove(JsonAttributes.WORKFLOW_SUB_STATE);
            }
            return JsonUtils.toJsonString(objectNode);
        }).getOrElseGet(e -> {
            // exception will be trigger in rx chain
            contextLogger.error("TLDBClientRxImpl: injectId and ownerId failed.", e);
            return null;
        });
    }

    /**
     * inject ownerId and id into payloads if missing
     * removes substate field if empty string
     * @param jsons - json payloads
     * @param ownerId - ownerId from request
     * @param contextLogger - logger
     * @return - modified jsons
     */
    public static List<String> injectIdAndOwnerId(List<String> jsons, String ownerId, ContextLogger contextLogger) {
        return Try.of(() -> {
            List<JsonNode> jsonNodes = convertToJsonNode(jsons);
            List<String> modifiedJson = new ArrayList<>();
            for (JsonNode jsonNode : jsonNodes) {
                ObjectNode objectNode = (ObjectNode) jsonNode;
                if (ownerId != null) {
                    objectNode.put(JsonAttributes.OWNER_ID, ownerId);
                } else {
                    objectNode.remove(JsonAttributes.OWNER_ID);
                }

                JsonNode idNode = jsonNode.get(JsonAttributes.ID);
                if (idNode == null) {
                    String id = Guid.type1();
                    objectNode.put(JsonAttributes.ID, id);
                }

                if (objectNode.has(JsonAttributes.WORKFLOW_SUB_STATE)
                        && StringUtils.isEmpty(objectNode.get(JsonAttributes.WORKFLOW_SUB_STATE).textValue())) {
                    objectNode.remove(JsonAttributes.WORKFLOW_SUB_STATE);
                }
                modifiedJson.add(JsonUtils.toJsonString(objectNode));
            }
            return modifiedJson;
        }).getOrElseGet(e -> {
            // exception will be trigger in rx chain
            contextLogger.error("TLDBClientRxImpl: injectId and ownerId failed.", e);
            return null;
        });
    }

    /**
     * inject id and ownerId to write batch
     * removes sub state is empty string
     * @param batch - write batch
     * @param ownerId - ownerId from request
     * @param contextLogger - logger
     * @return WriteBatchImpl
     */
    public static WriteBatchImpl injectIdAndOwnerIdToBatch(WriteBatch batch, String ownerId,
                                                           ContextLogger contextLogger) {

        return Try.of(() -> {
            WriteBatchImpl tldbWriteBatch = (WriteBatchImpl) batch;
            Map<TLDBOperations, List<String>> map = tldbWriteBatch.getTLDBOperationsJsonMap();
            Map<FactGenerator.Action, List<String>> jsonMap = tldbWriteBatch.getJsonMap();
            for (TLDBOperations action : map.keySet()) {
                if (action.equals(TLDBOperations.DELETE)) {
                    continue;
                }
                List<String> jsons = map.get(action);
                List<JsonNode> jsonNodes = convertToJsonNode(jsons);
                List<String> modifiedJson = new ArrayList<>();
                for (JsonNode jsonNode : jsonNodes) {
                    ObjectNode objectNode = (ObjectNode) jsonNode;
                    if (ownerId != null) {
                        objectNode.put(JsonAttributes.OWNER_ID, ownerId);
                    } else {
                        objectNode.remove(JsonAttributes.OWNER_ID);
                    }

                    JsonNode idNode = jsonNode.get(JsonAttributes.ID);
                    if (idNode == null) {
                        String id = Guid.type1();
                        objectNode.put(JsonAttributes.ID, id);
                    }

                    if (objectNode.has(JsonAttributes.WORKFLOW_SUB_STATE)
                            && StringUtils.isEmpty(objectNode.get(JsonAttributes.WORKFLOW_SUB_STATE).textValue())) {
                        objectNode.remove(JsonAttributes.WORKFLOW_SUB_STATE);
                    }
                    modifiedJson.add(JsonUtils.toJsonString(objectNode));
                }
                map.put(action, modifiedJson);
                if (action.equals(TLDBOperations.SAVE) || action.equals(TLDBOperations.UPDATE)) {
                    jsonMap.put(FactGenerator.Action.UPDATE, modifiedJson);
                } else if (action.equals(TLDBOperations.CREATE)) {
                    jsonMap.put(FactGenerator.Action.CREATE, modifiedJson);
                }
            }
            return tldbWriteBatch;
        }).getOrElseGet(e -> {
            // exception will be trigger in rx chain
            contextLogger.error("TLDBClientRxImpl: injectId and ownerId failed.", e);
            return null;
        });
    }

    /**
     * inject id and ownerId to write batch
     * removes sub state is empty string
     * @param batch - write batch
     * @param ownerId - ownerId from request
     * @param contextLogger - logger
     * @param dbRx - TLDBDelegator to interact with db
     * @param readContextPack - readContext
     * @param idExists - list of id's exist in db
     *@return WriteBatchImpl
     */
    public static WriteBatchImpl injectIdAndOwnerIdToBatch(WriteBatch batch, String ownerId,
                                                           ContextLogger contextLogger, TLDBDelegator dbRx,
                                                           TLDBDelegator.ReadContextPack readContextPack,
                                                           Set<String> idExists) {
        return Try.of(() -> {
            WriteBatchImpl tldbWriteBatch = (WriteBatchImpl) batch;
            Map<TLDBOperations, List<String>> map = tldbWriteBatch.getTLDBOperationsJsonMap();
            Map<FactGenerator.Action, List<String>> jsonMap = tldbWriteBatch.getJsonMap();
            boolean isCreateFirst = true;
            boolean isUpdateFirst = true;
            List<String> pks = new ArrayList<>();
            Map<String, String> mapPkToRequestedDoc = new HashMap<>();
            Map<String, Boolean> mapPkToIsExists = new HashMap<>();
            for (TLDBOperations action : map.keySet()) {
                if (action.equals(TLDBOperations.DELETE)) {
                    continue;
                }
                List<String> jsons = map.get(action);
                List<JsonNode> jsonNodes = convertToJsonNode(jsons);
                List<String> modifiedJson = new ArrayList<>();
                List<String> modifiedJsonSaveUpdate = Collections.synchronizedList(new ArrayList<>());
                List<String> modifiedJsonSaveCreate = Collections.synchronizedList(new ArrayList<>());
                for (JsonNode jsonNode : jsonNodes) {
                    ObjectNode objectNode = (ObjectNode) jsonNode;
                    if (ownerId != null) {
                        objectNode.put(JsonAttributes.OWNER_ID, ownerId);
                    } else {
                        objectNode.remove(JsonAttributes.OWNER_ID);
                    }

                    if (objectNode.has(JsonAttributes.WORKFLOW_SUB_STATE)
                            && StringUtils.isEmpty(objectNode.get(JsonAttributes.WORKFLOW_SUB_STATE).textValue())) {
                        objectNode.remove(JsonAttributes.WORKFLOW_SUB_STATE);
                    }

                    JsonNode idNode = jsonNode.get(JsonAttributes.ID);
                    if (action == TLDBOperations.SAVE) {
                        if (idNode == null) {
                            String id = Guid.type1();
                            objectNode.put(JsonAttributes.ID, id);
                            modifiedJsonSaveCreate.add(JsonUtils.toJsonString(objectNode));
                            contextLogger.debug("injectIdAndOwnerIdToBatch : TLDBOperations (SAVE) {}",
                                    JsonUtils.toJsonString(objectNode));
                        } else {
                            String schemaId = JsonUtils
                                    .toJsonString(jsonNode
                                            .get(com.tracelink.wv.utils.common.util.json.JsonAttributes.SCHEMA_ID));
                            String id = JsonUtils.toJsonString(idNode);
                            if (id != null) {
                                String pk = schemaId + "#" + id;
                                mapPkToRequestedDoc.put(pk, JsonUtils.toJsonString(objectNode));
                                mapPkToIsExists.put(pk, false);
                                pks.add(pk);
                            }
                        }

                    } else if (idNode == null) {
                        String id = Guid.type1();
                        objectNode.put(JsonAttributes.ID, id);
                        modifiedJson.add(JsonUtils.toJsonString(objectNode));
                    }

                }

                if (action.equals(TLDBOperations.SAVE)) {
                    dbRx.getMany(List.of(JsonUtils.toJsonString(pks)),
                                    readContextPack).map(ReadResult::documents)
                            .doOnSuccess(entryList -> {
                                for (ReadResultEntry readResultEntry : entryList) {
                                    Optional<String> optionalPk = readResultEntry.primaryKey();
                                    optionalPk.ifPresent(pk -> {
                                        TimedCache.put(pk, readResultEntry);
                                        mapPkToIsExists.put(pk, true);
                                    });

                                }
                            });
                }

                for (String pk : pks) {
                    if (mapPkToIsExists.get(pk) == true) {
                        modifiedJsonSaveUpdate.add(mapPkToRequestedDoc.get(pk));
                    } else {
                        modifiedJsonSaveCreate.add(mapPkToRequestedDoc.get(pk));
                    }
                }

                if (action.equals(TLDBOperations.UPDATE)) {
                    if (isUpdateFirst) {
                        map.put(action, modifiedJson);
                        jsonMap.put(FactGenerator.Action.UPDATE, modifiedJson);
                        isUpdateFirst = false;

                    } else {
                        map.computeIfAbsent(action, k -> new ArrayList<>())
                                .addAll(modifiedJson);
                        jsonMap.computeIfAbsent(FactGenerator.Action.UPDATE, k -> new ArrayList<>())
                                .addAll(modifiedJson);
                    }

                } else if (action.equals(TLDBOperations.CREATE)) {
                    if (isCreateFirst) {
                        map.put(action, modifiedJson);
                        jsonMap.put(FactGenerator.Action.CREATE, modifiedJson);
                        isCreateFirst = false;
                    } else {
                        map.computeIfAbsent(action, k -> new ArrayList<>())
                                .addAll(modifiedJson);
                        jsonMap.computeIfAbsent(FactGenerator.Action.CREATE, k -> new ArrayList<>())
                                .addAll(modifiedJson);
                    }

                } else if (action.equals(TLDBOperations.SAVE)) {
                    if (isCreateFirst) {
                        map.put(action, modifiedJsonSaveCreate);
                        contextLogger.debug("injectIdAndOwnerIdToBatch : modifiedJsonSaveCreate {}",
                                modifiedJsonSaveCreate);
                        jsonMap.put(FactGenerator.Action.CREATE, modifiedJsonSaveCreate);
                        isCreateFirst = false;
                    } else {
                        map.computeIfAbsent(action, k -> new ArrayList<>())
                                .addAll(modifiedJsonSaveCreate);
                        jsonMap.computeIfAbsent(FactGenerator.Action.CREATE, k -> new ArrayList<>())
                                .addAll(modifiedJsonSaveCreate);
                    }

                    if (isUpdateFirst) {
                        map.put(action, modifiedJsonSaveUpdate);
                        jsonMap.put(FactGenerator.Action.UPDATE, modifiedJsonSaveUpdate);
                        isUpdateFirst = false;

                    } else {
                        map.computeIfAbsent(action, k -> new ArrayList<>())
                                .addAll(modifiedJsonSaveUpdate);
                        jsonMap.computeIfAbsent(FactGenerator.Action.UPDATE, k -> new ArrayList<>())
                                .addAll(modifiedJsonSaveUpdate);
                    }
                }

            }
            return tldbWriteBatch;
        }).getOrElseGet(e -> {
            // exception will be trigger in rx chain
            contextLogger.error("TLDBClientRxImpl: injectId and ownerId failed.", e);
            return null;
        });
    }

    public static String getDatameshFactMessageType(MessageClientRx messageClient) {
        return isMPFv2(messageClient.getMpfVersion() == MPFVersion.V2);
    }

    public static String getDatameshFactMessageType(MessageClient messageClient) {
        return isMPFv2(messageClient.getMpfVersion() == MPFVersion.V2);
    }

    private static String isMPFv2(boolean isMPFv2) {
        return isMPFv2 ? ProcessChainUtils.DATAMESH_FACT_MESSAGE_TYPE_SUB_TYPE
                : ProcessChainUtils.DATAMESH_FACT_MESSAGE_TYPE;
    }
}

