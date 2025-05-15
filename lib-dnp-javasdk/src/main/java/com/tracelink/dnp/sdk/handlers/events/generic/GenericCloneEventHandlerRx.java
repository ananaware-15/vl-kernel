package com.tracelink.dnp.sdk.handlers.events.generic;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import com.tracelink.dnp.sdk.models.rot.ROTSchemaWrapper;
import com.tracelink.dnp.sdk.models.rot.ROTFields;
import com.tracelink.dnp.sdk.models.rot.RFTExtField;
import com.tracelink.dnp.sdk.models.rot.ROTSchema;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.commons.lang3.StringUtils.EMPTY;

public class GenericCloneEventHandlerRx extends GenericEventHandlerRx {

    /**
     * Construct a new GenericCloneEventHandlerRx.
     *
     * @param dataObject - Data object name
     */
    public GenericCloneEventHandlerRx(String dataObject) {
        super(dataObject, DataObjectEventType.CLONE);
    }

    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {

        var wvClient = new WvClientRx(context, eventType);
        Single<String> readSource = Try.ofNullable(event.get("id"))
                .mapException(ex -> new IllegalArgumentException("'id' missing"))
                .map(Object::toString)
                .toSingle()
                .flatMap(id -> wvClient.read(id, schemaId))
                .doOnError(ex -> logError(context, ex));
        var logger = context.log();
        var schemaIdsAndSubTypes = List.of(Pair.of(schemaId, EMPTY));
        var solutionId = context.solution().id();

        var readSchemaJson = TLRedisClientRegistry.getProvider()
                .getClient()
                .flatMap(redisClient -> {
                    if (StringUtils.isNotEmpty(solutionId)) {
                        var redisKeys = schemaIdsAndSubTypes.stream()
                                .map((schemaIdAndSubType) -> {
                                    logger.debug("Redis genkey is {} :", genKey(solutionId, schemaIdAndSubType));
                                    return genKey(solutionId, schemaIdAndSubType);
                                })
                                .distinct()
                                .collect(Collectors.toList());
                        return redisClient.rxGetMultiHashFieldValue("SMDM_ROT_SCHEMA_TABLE", redisKeys, logger)
                                .map(rotSchemas -> Optional.ofNullable(rotSchemas.get(redisKeys.get(0)))
                                        .orElse(EMPTY))// TODO handle not found case
                                .onErrorResumeNext((throwable) -> {
                                    logger.error("Error while connecting to Redis: {}", throwable.getMessage());
                                    return Single.error(new RuntimeException("Error connecting to Redis: "
                                            + throwable.getMessage(), throwable));
                                });
                    }
                    return Single.just(EMPTY);
                });

        var pairSourceObjAndSchema = readSource
                .flatMap(sourceObjectJson ->
                    JsonObject.fromJson(sourceObjectJson)
                            .toSingle()
                            .flatMap(sourceObject ->
                                    readSchemaJson
                                            .map(this::parseROTSchema)
                                            .map(schemaMap -> Pair.of(sourceObject, schemaMap))));
        var processing = pairSourceObjAndSchema
                .map(pair -> cloneObject(context, pair.getValue(), pair.getKey()))
                .flatMap(clonedObject -> {
                    // TODO handle cloned object being empty
                    String id = DnpUtils.uuid();
                    return Single.just(clonedObject.get())
                            .map(obj ->
                                    new GenericTLObject().with("id", id)
                                            .with("objectType", schemaId)
                                            .with("schemaId", schemaId)
                                            .with("schemaVersion", schemaVersion)
                                            .with("data", obj))
                            .map(obj -> EventUtils.appendSchemaVersionToEvent(obj, schemaVersion))
                            .map(JsonObject::of)
                            .flatMap(jsonObject -> wvClient.create(id, jsonObject.toString()))
                            .map(objectId -> new GenericTLObject().with("id", objectId));
                });

        return processing.doOnError(ex -> logError(context, ex));
    }

    private ROTSchemaWrapper parseROTSchema(String schemaJson) {
        ObjectMapper objectMapper = new ObjectMapper();
        ROTSchemaWrapper rotSchema;
        objectMapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        try {
            rotSchema =  objectMapper.readValue(schemaJson, ROTSchemaWrapper.class);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
        return rotSchema;
    }

    private Optional<GenericTLObject> cloneObject(DnpContextRx context,
                                        ROTSchemaWrapper rotSchemaWrapper,
                                        JsonObject sourceObject) {
        ROTSchema rotSchema = rotSchemaWrapper.getSchema();
        if (sourceObject.containsKey("data")) {
            var data = sourceObject.getJsonObject("data");
            JsonObject clonedObject = new JsonObject();
            ROTFields fields = rotSchema.getROTFields();
            fields.getData()
                    .forEach((fieldName, rftExtField) ->
                            cloneForFieldType(data, fieldName, rftExtField, clonedObject));
            return Optional.of(Json.decodeValue(clonedObject.toString(), GenericTLObject.class));
        }
        return Optional.empty();
    }

    private void cloneForFieldType(
            JsonObject parentSourceObj, String fieldName, RFTExtField rftExtField, JsonObject targetCloneObject) {

        var tlFieldType = rftExtField.getTlFieldType();
        var fieldType = tlFieldType.getFieldType();
        var fieldProperties = tlFieldType.getFtProperties();
        if (!parentSourceObj.containsKey(fieldName)) {
            return; // TODO check if need to return JSONObject, JsonArray etc
        }

        System.out.println("Processing field: " + fieldName);
        Object value = parentSourceObj.getValue(fieldName);
        var localSourceObj = new JsonObject().put(fieldName, value);
        JsonObject localClonedObject = new JsonObject();
        String cloneAction = Optional.ofNullable(fieldProperties.getCloneAction()).orElse("DO_NOT_CLONE");
        switch (fieldType) {
            case "rftGroup":
                var clonedGroup = cloneGroup(fieldName, cloneAction, rftExtField, parentSourceObj, localClonedObject);
                clonedGroup.ifPresent(grp -> targetCloneObject.put(fieldName, grp));
                break;
            case "rftCollection":
                var clonedCollection = cloneCollection(fieldName, cloneAction, rftExtField, (JsonArray) value, localClonedObject);
                clonedCollection.ifPresent(collection -> targetCloneObject.put(fieldName, collection));
                break;
            default:
                cloneFieldForAction(localSourceObj, fieldName, fieldType,
                        rftExtField, cloneAction, targetCloneObject);
                break;
        }
        System.out.println("Success Processing field: " + fieldName);
        // targetCloneObject.put(fieldName, localClonedObject);
    }

    private static void cloneFieldForAction(JsonObject sourceObject, String fieldName, String fieldType,
                                            RFTExtField rftExtField, String cloneAction, JsonObject localClonedObject) {
        var fieldTypeJson = JsonObject.mapFrom(rftExtField.getTlFieldType().getFtProperties())
                .orElse(new JsonObject());
        switch (cloneAction) {
            case "CLONE":
                cloneField(sourceObject, localClonedObject, fieldName);
                break;
            case "USER_INPUT":
                break;
            case "USER_CLONABLE":
                break;
            case "DO_NOT_CLONE":
            default:
                // Apply default value if defined
                SchemaUtils.getDefaultValue(fieldType, fieldTypeJson)
                        .ifPresent(defaultValue -> localClonedObject.put(fieldName, defaultValue));
                break;
        }
    }

    private static void cloneField(JsonObject source, JsonObject target, String fieldName) {
        if (source.containsKey(fieldName)) {
            target.put(fieldName, source.getValue(fieldName));
        }
    }

    private Optional<JsonObject> cloneGroup(String groupName, String cloneAction, RFTExtField rftExtField,
                            Object localSourceObj, Object clonedParentObject) {
        if (StringUtils.equals(cloneAction, "DO_NOT_CLONE")) {
            return Optional.empty();
        }

        var value = ((JsonObject) localSourceObj).getJsonObject(groupName);
        var targetGroup = new JsonObject();
        var fieldsMap = rftExtField.getFields();
        fieldsMap.forEach((fieldName, field) -> {
            cloneForFieldType(value, fieldName, field, targetGroup);
        });

        //TODO need recursive operation to clone fields of group(could be collections or simple fields or groups again)
        // ((JsonObject) clonedParentObject).put(groupName, targetGroup);
        return Optional.of(targetGroup);
    }

    private Optional<JsonArray> cloneCollection(String collectionName, String cloneAction, RFTExtField rftExtField,
                                 JsonArray localSourceObj, Object clonedParentObject) {
        //TODO handle case where collection is of group/typeDef
        if (StringUtils.equals(cloneAction, "DO_NOT_CLONE")) {
            return Optional.of(new JsonArray());
        }
        var visualization = rftExtField.getTlFieldType().getFtProperties().getVisualization();
        // TODO possibly LIST, SET and TABLE/MAP.. not sure

        if ("LIST".equals(visualization)) {
            //JsonArray collectionSourceObject = localSourceObj.getJsonArray(collectionName);
            List<JsonObject> targetCollection = new ArrayList<>();
            var collectionSchema = rftExtField.getFields().values().stream().findFirst();
            if (collectionSchema.isEmpty()) {
                return Optional.of(new JsonArray());
            }

            var collection = collectionSchema.get();
            if (StringUtils.equals(collection.getTlFieldType().getFieldType(), "rftGroup")) {
                List<Map<String, Object>> listOfSourceObjCollection = localSourceObj.getList();
                var collectionSize = listOfSourceObjCollection.size();
                for (int i = 0; i < collectionSize; i++) {
                    Map<String, Object> sourceObjectItem = listOfSourceObjCollection.get(i);
                    var targetJsonObject = new JsonObject();
                    collection.getFields().forEach((itemName, itemField) -> {
                        var parentObjectForLocal = new JsonObject();
                        sourceObjectItem.forEach((key, value) -> parentObjectForLocal.put(key, value));
                        cloneForFieldType(parentObjectForLocal, itemName, itemField, targetJsonObject);
                    });
                    targetCollection.add(targetJsonObject);
                }
                return Optional.of(new JsonArray(targetCollection));
            } else {
                return Optional.of(localSourceObj);
            }
        }
        return Optional.of(new JsonArray());
    }

    private static class AdditionalInput {
        Map<String, Object> fieldInput;
        List fieldsToClone;
    }

    private AdditionalInput parseAdditionalInput(String additionalInputJson) {
        AdditionalInput result = new AdditionalInput();
        try {
            JsonObject additionalInput = JsonObject.fromJson(additionalInputJson).get();

            // Parse fieldInput
            String fieldInputStr = additionalInput.getString("fieldInput");
            result.fieldInput = new HashMap<>();
            JsonArray fieldInputArray = JsonArray.fromJson(fieldInputStr).get();
            for (int i = 0; i < fieldInputArray.size(); i++) {
                JsonObject fieldObj = fieldInputArray.getJsonObject(i);
                fieldObj.forEach(entry -> result.fieldInput.put(entry.getKey(), entry.getValue()));
            }

            // Parse fieldsToClone
            String fieldsToCloneStr = additionalInput.getString("fieldsToClone");
            result.fieldsToClone = JsonArray.fromJson(fieldsToCloneStr).get().getList();

            return result;
        } catch (Exception e) {
            throw new IllegalArgumentException("Failed to parse additionalInput", e);
        }
    }

    // TODO to be moved/used from wv-utils
    private String genKey(String solutionId, Pair<String, String> schemaIdAndSubType) {
        return genKey(solutionId, (String)schemaIdAndSubType.getLeft(), (String)schemaIdAndSubType.getRight());
    }

    private String genKey(String solutionId, String schemaId, String subType) {
        String owningAppName = schemaId.split(":")[0];
        return StringUtils.isEmpty(subType) ? genBaseSchemaKey(schemaId) :
                genSubTypeSchemaKey(solutionId, owningAppName, subType);
    }

    private String genBaseSchemaKey(String schemaId) {
        return schemaId;
    }

    private String genSubTypeSchemaKey(String solutionId, String owningAppName, String subType) {
        return solutionId + "::" + owningAppName + ":" + subType;
    }

}
