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
                    String id = DnpUtils.uuid();
                    return Single.just(clonedObject)
                            .map(obj ->
                                    new GenericTLObject().with("id", id)
                                            .with("objectType", schemaId)
                                            .with("schemaId", schemaId)
                                            .with("schemaVersion", schemaVersion)
                                            .with("data", obj))
                            .map(obj -> EventUtils.appendSchemaVersionToEvent(obj, schemaVersion))
                            .map(Json::encode)
                            .flatMap(jsonObject -> wvClient.create(id, jsonObject))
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

    private GenericTLObject cloneObject(DnpContextRx context,
                                        ROTSchemaWrapper rotSchemaWrapper,
                                        Object sourceObject) {
        ROTSchema rotSchema = rotSchemaWrapper.getSchema();
        var source = (JsonObject) sourceObject;
        var data = source.getJsonObject("data");
        JsonObject clonedObject = new JsonObject();
        ROTFields fields = rotSchema.getROTFields();
        fields.getData()
                .forEach((fieldName, rftExtField) ->
                        cloneForFieldType(data, fieldName, rftExtField, clonedObject));
        return Json.decodeValue(clonedObject.toString(), GenericTLObject.class);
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
        String cloneAction = Optional.ofNullable(fieldProperties.getCloneAction())
                .orElse("DO_NOT_CLONE");
        switch (fieldType) {
            case "rftGroup":
                cloneGroup(fieldName, cloneAction, rftExtField, localSourceObj, localClonedObject);
                break;
            case "rftCollection":
                cloneCollection(fieldName, cloneAction, rftExtField, value, localClonedObject);
                break;
            default:
                cloneFieldForAction((JsonObject) localSourceObj, fieldName, fieldType,
                        rftExtField, cloneAction, localClonedObject);
                break;
        }
        System.out.println("Success Processing field: " + fieldName);
        targetCloneObject.put(fieldName, localClonedObject);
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

    private void cloneGroup(String groupName, String cloneAction, RFTExtField rftExtField,
                            Object localSourceObj, Object clonedParentObject) {
        if (StringUtils.equals(cloneAction, "DO_NOT_CLONE")) {
            return;
        }

        var value = ((JsonObject) localSourceObj).getJsonObject(groupName);
        var targetGroup = new JsonObject();
        var fieldsMap = rftExtField.getFields();
        fieldsMap.forEach((fieldName, field) -> {
            cloneForFieldType(value, fieldName, field, targetGroup);
        });

        //TODO need recursive operation to clone fields of group(could be collections or simple fields or groups again)
        ((JsonObject) clonedParentObject).put(groupName, targetGroup);
    }

    private void cloneCollection(String collectionName, String cloneAction, RFTExtField rftExtField,
                                 Object localSourceObj, Object clonedParentObject) {
        //TODO handle case where collection is of group/typeDef
        if (StringUtils.equals(cloneAction, "DO_NOT_CLONE")) {
            ((JsonObject) clonedParentObject).put(collectionName, new JsonArray());
            return;
        }
        var visualization = rftExtField.getTlFieldType().getFtProperties().getVisualization();
        // TODO possibly LIST, SET and TABLE/MAP.. not sure

        if ("LIST".equals(visualization) && localSourceObj instanceof JsonArray) {

            JsonArray sourceCollection = (JsonArray) localSourceObj;
            List<Object> targetCollection = new ArrayList<>();
            var collectionSchema = rftExtField.getFields().values().stream().findFirst();
            collectionSchema.ifPresent(collection ->
                    sourceCollection.getList().stream().peek(item -> {
                        var clonedCollectionItem = new JsonObject();
                        cloneForFieldType((JsonObject) item, collectionName, collection, clonedCollectionItem);
                        targetCollection.add(clonedCollectionItem);
                    }));
            ((JsonObject) clonedParentObject).put(collectionName, new JsonArray(targetCollection));
        }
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
