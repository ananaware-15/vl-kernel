package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import io.reactivex.Single;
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
        var sourceObjId = event.get("id");
        Single<String> readSource = Try.ofNullable(sourceObjId)
                .mapException(ex -> new IllegalArgumentException("'id' missing"))
                .map(Object::toString)
                .toSingle()
                .flatMap(id -> wvClient.read(id, schemaId))
                .doOnError(ex -> logError(context, ex));

        var logger = context.log();
        //TODO consider subType schema
        var schemaIdAndSubTypePair = Pair.of(schemaId, EMPTY);
        var solutionId = context.solution().id();

        var readSchemaJson = TLRedisClientRegistry.getProvider()
                .getClient()
                .flatMap(redisClient -> {
                    var rotSchemaKey = genKey(solutionId, schemaIdAndSubTypePair);
                    return redisClient.rxGetMultiHashFieldValue("SMDM_ROT_SCHEMA_TABLE", List.of(rotSchemaKey), logger)
                            .map(rotSchemas -> Optional.ofNullable(rotSchemas.get(rotSchemaKey))
                                    .orElseThrow(() -> new RuntimeException("ROT schema not found in redis for "
                                            + rotSchemaKey)))
                            .doOnError(ex -> {
                                logger.error("Error while fetching ROT schema for " + rotSchemaKey, ex);
                            });
                });

        var pairSourceObjAndSchema = readSource
                .flatMap(sourceObjectJson -> JsonObject.fromJson(sourceObjectJson)
                        .toSingle()
                        .flatMap(sourceObj -> readSchemaJson
                                .flatMap(schemaJson -> Json.decodeValueRelaxed(schemaJson, ROTSchemaWrapper.class)
                                        .toSingle()
                                        .map(schema -> Pair.of(sourceObj, schema)))));

        var processing = pairSourceObjAndSchema
                .flatMap(pair -> cloneObject(context, pair.getKey(), pair.getValue())
                        .toSingle()
                        .flatMap(clonedObject -> {
                            String id = DnpUtils.uuid();
                            var newObj = new GenericTLObject().with("id", id)
                                    .with("objectType", schemaId)
                                    .with("schemaId", schemaId)
                                    .with("schemaVersion", schemaVersion)
                                    .with("data", clonedObject);
                            var objToSave =  EventUtils.appendSchemaVersionToEvent(newObj, schemaVersion);
                            return Json.encode(objToSave)
                                    .toSingle()
                                    .flatMap(objString -> wvClient.create(id, objString))
                                    .map(objectId -> new GenericTLObject().with("id", objectId));
                        }));

        return processing.doOnError(ex -> logError(context, ex));
    }

    private Try<GenericTLObject> cloneObject(DnpContextRx context,
                                        JsonObject sourceObject, ROTSchemaWrapper rotSchemaWrapper) {
        ROTSchema rotSchema = rotSchemaWrapper.getSchema();
        if (sourceObject.containsKey("data")) {
            var sourceData = sourceObject.getJsonObject("data");
            JsonObject clonedObject = new JsonObject();
            ROTFields schemaFields = rotSchema.getROTFields();
            schemaFields.getData()
                    .forEach((fieldName, fieldSchema) ->
                            cloneForFieldType(context, sourceData, fieldName, fieldSchema, clonedObject));
            return Json.convertValue(clonedObject, GenericTLObject.class);
        }
        return Try.failure(new IllegalStateException("Data field not found in source object"));
    }

    private void cloneForFieldType(DnpContextRx context, JsonObject parentSourceObj,
                                   String fieldName, RFTExtField fieldSchema, JsonObject targetCloneObject) {

        var tlFieldType = fieldSchema.getTlFieldType();
        var fieldType = tlFieldType.getFieldType();
        var fieldProperties = tlFieldType.getFtProperties();
        if (!parentSourceObj.containsKey(fieldName)) {
            // as source object do not have this field, doesn't make sense to add default value in clone
            // checkApplyDefaultValue(fieldName, fieldType, targetCloneObject, getFieldTypeJson(fieldSchema));
            return;
        }

        context.log().info("Processing field: {}, type: {}", fieldName, fieldType);
        Object currentSourceObj = parentSourceObj.getValue(fieldName);
        String cloneAction = Optional.ofNullable(fieldProperties.getCloneAction())
                .orElse("DO_NOT_CLONE");

        switch (fieldType) {
            case "rftGroup":
                var clonedGroup = cloneGroup(context, fieldName, cloneAction, fieldSchema, parentSourceObj);
                clonedGroup.ifPresent(grp -> targetCloneObject.put(fieldName, grp));
                break;
            case "rftCollection":
                var clonedCollection = cloneCollection(context, cloneAction, fieldSchema, (JsonArray) currentSourceObj);
                clonedCollection.ifPresent(collection -> targetCloneObject.put(fieldName, collection));
                break;
            default:
                cloneFieldForAction(context, fieldName, cloneAction, fieldSchema,
                        fieldType, parentSourceObj, targetCloneObject);
                break;
        }
        context.log().info("Success in processing field: {}, type: {}", fieldName, fieldType);
    }

    private void cloneFieldForAction(DnpContextRx context,
                                     String fieldName, String cloneAction, RFTExtField fieldSchema,
                                     String fieldType, JsonObject sourceObject, JsonObject localClonedObject) {
        var fieldTypeJson = getFieldTypeJson(fieldSchema);
        switch (cloneAction) {
            case "CLONE":
                if (sourceObject.containsKey(fieldName)) {
                    localClonedObject.put(fieldName, sourceObject.getValue(fieldName));
                }
                break;
            case "USER_INPUT":
                break;
            case "USER_CLONABLE":
                break;
            case "DO_NOT_CLONE":
            default:
                // Apply default value if defined
                checkApplyDefaultValue(fieldName, fieldType, localClonedObject, fieldTypeJson);
                break;
        }
    }

    private static JsonObject getFieldTypeJson(RFTExtField fieldSchema) {
        return JsonObject.mapFrom(fieldSchema.getTlFieldType().getFtProperties())
                .orElse(new JsonObject());
    }

    private void checkApplyDefaultValue(String fieldName, String fieldType,
                                               JsonObject localClonedObject, JsonObject fieldTypeJson) {
        SchemaUtils.getDefaultValue(fieldType, fieldTypeJson)
                .ifPresent(defaultValue -> localClonedObject.put(fieldName, defaultValue));
    }

    private Optional<JsonObject> cloneGroup(DnpContextRx context, String groupName,
                                            String cloneAction, RFTExtField rftExtField, Object localSourceObj) {

        if (StringUtils.equals(cloneAction, "DO_NOT_CLONE")) {
            return Optional.empty();
        }

        var value = ((JsonObject) localSourceObj).getJsonObject(groupName);
        var targetGroup = new JsonObject();
        var fieldsMap = rftExtField.getFields();
        fieldsMap.forEach((fieldName, field) -> {
            cloneForFieldType(context, value, fieldName, field, targetGroup);
        });
        return Optional.of(targetGroup);
    }

    private Optional<JsonArray> cloneCollection(DnpContextRx context, String cloneAction,
                                                RFTExtField rftExtField, JsonArray localSourceObj) {
        if (StringUtils.equals(cloneAction, "DO_NOT_CLONE")) {
            return Optional.of(new JsonArray());
        }
        var visualization = rftExtField.getTlFieldType().getFtProperties().getVisualization();
        // TODO possibly LIST, SET and TABLE/MAP.. not sure

        //if ("LIST".equals(visualization)) {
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
                        cloneForFieldType(context, parentObjectForLocal, itemName, itemField, targetJsonObject);
                    });
                    targetCollection.add(targetJsonObject);
                }
                return Optional.of(new JsonArray(targetCollection));
            } else {
                return Optional.of(localSourceObj);
            }
        //}
        //return Optional.of(new JsonArray());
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

}
