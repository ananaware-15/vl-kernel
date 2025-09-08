package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.rot.ROTFields;
import com.tracelink.dnp.sdk.models.rot.RFTExtField;
import com.tracelink.dnp.sdk.models.rot.ROTSchema;
import com.tracelink.dnp.sdk.models.rot.FtProperties;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.HashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache.genKey;
import static java.lang.String.format;
import static org.apache.commons.lang3.StringUtils.EMPTY;

public class GenericCloneEventHandlerRx extends GenericEventHandlerRx {

    /**
     * Construct a new GenericCloneEventHandlerRx.
     *
     * @param dataObject - Data object name
     */
    public GenericCloneEventHandlerRx(String dataObject) {
        super(dataObject, DataObjectEventType.CLONE);
        ;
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
        var solutionId = context.solution().id();

        var pairSourceObjAndSchema = readSource
                .flatMap(sourceObjectJson -> JsonObject.fromJson(sourceObjectJson)
                        .toSingle()
                        .flatMap(sourceObj -> {
                            //TODO consider subType schema for TLDB edge case where they dont save subType in object
                            var subType = sourceObj.getString("subType", EMPTY);
                            var schemaIdAndSubTypePair = Pair.of(schemaId, subType);
                            return getSmdmRotSchemaFromRedisTable(solutionId, schemaIdAndSubTypePair, logger)
                                    .flatMap(schemaJson -> Json.decodeValueRelaxed(schemaJson, ROTSchema.class)
                                            .toSingle()
                                            .map(rotSchema -> Pair.of(sourceObj, rotSchema)));
                        }));

        return parseAdditionalInput(context, event)
                .toSingle()
                .flatMap(additionalInput -> pairSourceObjAndSchema
                        .flatMap(pair ->
                                cloneObject(context, pair.getKey(), pair.getValue(), additionalInput)
                                        .map(clonedObj -> Pair.of(pair.getKey(), clonedObj))
                                        .toSingle()
                        )
                        .flatMap(pair ->
                                insertClonedObject(pair.getKey(), pair.getValue(), additionalInput, wvClient))
                        .doOnError(ex -> logError(context, ex)));
    }

    Single<String> getSmdmRotSchemaFromRedisTable(String solutionId,
                                                  Pair<String, String> schemaIdAndSubTypePair,
                                                  ContextLogger logger) {

        TLROTSchemaInfoCache tlrotSchemaInfoCache = new TLROTSchemaInfoCache(logger);

        if (StringUtils.isEmpty(solutionId) && Objects.isNull(schemaIdAndSubTypePair)) {
            return Single.error(new IllegalArgumentException("Solution id & schema id are required"));
        }

        String rotSchemaKey = genKey(solutionId, schemaIdAndSubTypePair);

        return tlrotSchemaInfoCache.getRotEntriesFromRedis(List.of(rotSchemaKey), solutionId)
                .map(redisResult -> extractSchemaStringFromRedisSchema(logger, redisResult))
                .doOnError(ex -> logger.error("Error while fetching ROT schema for " + rotSchemaKey, ex))
                .map(rotSchemas -> {
                    if (rotSchemas.containsKey(rotSchemaKey)) {
                        return rotSchemas.get(rotSchemaKey);
                    }
                    throw new NotFoundException("ROT schema not found in redis for " + rotSchemaKey);
                });
    }

    Single<String> getSmdmRotSchemaFromRedisTableOld(String solutionId,
                                                  Pair<String, String> schemaIdAndSubTypePair,
                                                  ContextLogger logger) {
        return TLRedisClientRegistry.getProvider()
                .getClient()
                .flatMap(redisClient -> {
                    var rotSchemaKey = genKey(solutionId, schemaIdAndSubTypePair);
                    return redisClient.rxGetMultiHashFieldValue("SMDM_ROT_SCHEMA_TABLE", List.of(rotSchemaKey), logger)
                            .map(redisResult -> extractSchemaStringFromRedisSchema(logger, redisResult))
                            .doOnError(ex ->
                                    logger.error("Error while fetching ROT schema for " + rotSchemaKey, ex))
                            .map(rotSchemas ->
                                    Optional.ofNullable(rotSchemas.get(rotSchemaKey))
                                            .orElseThrow(() -> new NotFoundException("ROT schema not found "
                                                    + "in redis for " + rotSchemaKey)));
                });
    }

    static Map<String, String> extractSchemaStringFromRedisSchema(ContextLogger logger,
                                                                  Map<String, String> redisResult) {
        return redisResult.entrySet().stream()
                .collect(Collectors.toMap(
                    Map.Entry::getKey,
                    entry -> {
                        var value = entry.getValue();
                        var key = entry.getKey();
                        if (StringUtils.isEmpty(value)) {
                            logger.warn("Empty ROT schema for key: {}", key);
                            return EMPTY;
                        } else {
                            try {
                                JsonObject jsonObject = JsonObject.fromJson(value).get();
                                if (jsonObject.containsKey("schema")) {
                                    return jsonObject.getString("schema");
                                }
                                return value;
                            } catch (Exception ex) {
                                var errorMsg = format("Exception: %s, while processRedisResult ROT schema for key: %s)",
                                        ex.getMessage(), key);
                                logger.error(errorMsg);
                                throw new RuntimeException(errorMsg, ex);
                            }
                        }
                    }
                ));
    }


    Single<GenericTLObject> insertClonedObject(JsonObject sourceObject,
                                               GenericTLObject clonedObject,
                                               AdditionalInput additionalInput,
                                               WvClientRx wvClient) {
        String id = DnpUtils.uuid();

        var newObj = new GenericTLObject().with("id", id)
                .with("objectType", schemaId)
                .with("schemaId", schemaId)
                .with("schemaVersion", schemaVersion)
                .with("data", clonedObject);
        var objToSave = EventUtils.appendSchemaVersionToEvent(newObj, schemaVersion);

        Optional.ofNullable(sourceObject.getString("subType"))
                .ifPresent(subType -> objToSave.put("subType", subType));

        Optional.ofNullable(sourceObject.getString("subWorkflowName"))
                .ifPresent(subWorkflowName -> objToSave.put("subWorkflowName", subWorkflowName));

        var fieldInputs = additionalInput.getFieldInput();
        Optional.ofNullable(fieldInputs.getString("currentBaseState"))
                .ifPresent(currentBaseState -> objToSave.put("currentBaseState", currentBaseState));

        Optional.ofNullable(fieldInputs.getString("currentSubState"))
                .ifPresent(currentSubState -> objToSave.put("currentSubState", currentSubState));

        return Json.encode(objToSave)
                .toSingle()
                .flatMap(objString -> wvClient.create(id, objString))
                .map(objectId -> {
                    var createdObj = Map.of(
                            "id", objectId,
                            "objectTypeName", objectTypeName,
                            "dataVersion", 1,
                            "__typename", "MutateOperationResultEntryTypeDef");
                    var createdArr = List.of(createdObj);
                    return new GenericTLObject()
                            .with("created", createdArr);
                });
    }

    Try<GenericTLObject> cloneObject(
            DnpContextRx context, JsonObject sourceObject,
            ROTSchema rotSchema, AdditionalInput additionalInput) {

        var fieldsToClone = additionalInput.getFieldsToClone().containsKey("data")
                ? additionalInput.getFieldsToClone().getJsonObject("data")
                : additionalInput.getFieldsToClone();

        var fieldInputs = additionalInput.getFieldInput().containsKey("data")
                ? additionalInput.getFieldInput().getJsonObject("data")
                : additionalInput.getFieldInput();

        if (sourceObject.containsKey("data")) {
            var sourceData = sourceObject.getJsonObject("data");
            JsonObject clonedObject = new JsonObject();
            ROTFields schemaFields = rotSchema.getROTFields();
            schemaFields.getData()
                    .forEach((fieldName, fieldSchema) -> {
                        cloneForFieldType(context, sourceData, fieldName,
                                fieldSchema, fieldsToClone, clonedObject);
                        copyUserInputToTargetObject(context, fieldName,
                                fieldSchema, fieldInputs, clonedObject);
                    });

            return Json.convertValue(clonedObject, GenericTLObject.class);
        }
        return Try.failure(new IllegalStateException("Data field not found in source object"));
    }

    private void copyUserInputToTargetObject(DnpContextRx context,
                                             String fieldName, RFTExtField fieldSchema,
                                             JsonObject fieldInput, JsonObject clonedObject) {

        var fieldMeta = fieldSchema.getTlFieldType();
        var fieldType = fieldMeta.getFieldType();
        var ftProperties = Optional.ofNullable(fieldMeta.getFtProperties())
                .orElse(new FtProperties());
        var cloneAction = ftProperties.getCloneAction();

        //NOTE: even if group is set to be NOT cloned, if child fields are set & passed in USER_INPUT, we are storing it
        if (StringUtils.equals(fieldType, "rftGroup")) {
            if (cloneAction == null || StringUtils.equals(cloneAction, "DO_NOT_CLONE")) {
                return;
            }

            // NOTE user_clonable off at runtime but nested fields are passed user_input
            var localClonedObject = Try.ofNullable(clonedObject.getJsonObject(fieldName))
                    .orElse(new JsonObject());

            var fieldsMap = fieldSchema.getFields();
            fieldsMap.forEach((childFieldName, childFieldSchema) -> {
                var localFieldInput = Optional.ofNullable(fieldInput)
                        .map(input -> input.getJsonObject(fieldName))
                        .orElse(new JsonObject());
                copyUserInputToTargetObject(context, childFieldName,
                        childFieldSchema, localFieldInput, localClonedObject);
            });
            if (!localClonedObject.isEmpty()) {
                clonedObject.put(fieldName, localClonedObject);
            }
        } else if (StringUtils.equals(fieldType, "rftCollection")) {
            return;
            //context.log().debug("rftCollection for copy user_input: {}", fieldName);
            // not supported
        } else {
            var value = fieldInput.getValue(fieldName);
            if (StringUtils.equals(cloneAction, "USER_INPUT") && Objects.nonNull(value)) {
                clonedObject.put(fieldName, value);
            }
        }
    }

    private void cloneForFieldType(DnpContextRx context, JsonObject parentSourceObj,
                                   String fieldName, RFTExtField fieldSchema,
                                   JsonObject fieldsToClone, JsonObject targetCloneObject) {

        var tlFieldType = fieldSchema.getTlFieldType();
        var fieldType = tlFieldType.getFieldType();
        var fieldProperties = Optional.ofNullable(tlFieldType.getFtProperties())
                .orElse(new FtProperties());
        if (!(parentSourceObj.containsKey(fieldName))) {
            // as source object do not have this field, doesn't make sense to add default value in clone
            // checkApplyDefaultValue(fieldName, fieldType, targetCloneObject, getFieldTypeJson(fieldSchema));
            return;
        }

        String cloneAction = Optional.ofNullable(fieldProperties.getCloneAction())
                .orElse("DO_NOT_CLONE");
        switch (fieldType) {
            case "rftGroup":
                cloneGroup(context, fieldName, cloneAction, fieldSchema, fieldsToClone, parentSourceObj)
                        .ifPresent(grp ->
                                targetCloneObject.put(fieldName, grp));
                break;
            case "rftCollection":
                var collectionFieldOpt = fieldSchema.getFields().values().stream().findFirst();
                cloneAction = collectionFieldOpt
                        .map(collectionField -> collectionField.getTlFieldType().getFtProperties().getCloneAction())
                        .orElse("DO_NOT_CLONE");
                Object currentSourceObj = parentSourceObj.getValue(fieldName);
                cloneCollection(context,
                        fieldName, cloneAction, fieldSchema, fieldsToClone, (JsonArray) currentSourceObj)
                        .ifPresent(collection -> targetCloneObject.put(fieldName, collection));
                break;
            default:
                var localFieldsToClone = fieldsToClone.containsKey(fieldName)
                        ? new JsonObject().put(fieldName, fieldsToClone.getValue(fieldName))
                        : new JsonObject();
                cloneFieldForAction(context, fieldName, cloneAction, fieldSchema,
                        fieldType, parentSourceObj, localFieldsToClone, targetCloneObject);
                break;
        }
    }

    void cloneFieldForAction(
            DnpContextRx context, String fieldName, String cloneAction, RFTExtField fieldSchema,
            String fieldType, JsonObject sourceObject, JsonObject fieldsToClone, JsonObject localClonedObject) {

        switch (cloneAction) {
            case "CLONE":
                if (sourceObject.containsKey(fieldName)) {
                    localClonedObject.put(fieldName, sourceObject.getValue(fieldName));
                }
                break;
            case "USER_INPUT":
                // This is handled post cloning operation.
                break;
            case "USER_CLONABLE":
                if (Objects.nonNull(fieldsToClone) && fieldsToClone.containsKey(fieldName)) {
                    localClonedObject.put(fieldName, sourceObject.getValue(fieldName));
                }
                break;
            case "DO_NOT_CLONE":
            default:
                var fieldTypeJson = getFieldTypeJson(fieldSchema);
                // Apply default value if defined
                checkApplyDefaultValue(fieldName, fieldType, localClonedObject, fieldTypeJson);
                break;
        }
    }

    private JsonObject getFieldTypeJson(RFTExtField fieldSchema) {
        return JsonObject.mapFrom(fieldSchema.getTlFieldType().getFtProperties())
                .orElse(new JsonObject());
    }

    void checkApplyDefaultValue(String fieldName, String fieldType,
                                JsonObject localClonedObject, JsonObject fieldTypeJson) {

        SchemaUtils.getDefaultValue(fieldType, fieldTypeJson)
                .ifPresent(defaultValue -> localClonedObject.put(fieldName, defaultValue));
    }

    private Optional<JsonObject> cloneGroup(DnpContextRx context, String groupName,
                                            String cloneAction, RFTExtField rftExtField,
                                            JsonObject localFieldsToClone, Object localSourceObj) {

        if (StringUtils.equals(cloneAction, "DO_NOT_CLONE")) {
            return Optional.empty();
        }

        var groupClonableFields = Optional.ofNullable(localFieldsToClone)
                .map(input -> input.getValue(groupName));
        if (StringUtils.equals(cloneAction, "USER_CLONABLE") && groupClonableFields.isEmpty()) {
            return Optional.empty();
        }
        var targetGroup = new JsonObject();
        var fieldsMap = rftExtField.getFields();

        fieldsMap.forEach((fieldName, field) -> {
            JsonObject fieldsToClone = groupClonableFields
                    .map(clonableFields -> getLocalFieldsToClone(context, fieldName, clonableFields))
                    .orElse(new JsonObject());

            var value = Try.ofNullable(((JsonObject) localSourceObj).getJsonObject(groupName))
                    .orElse(new JsonObject());
            cloneForFieldType(context, value, fieldName, field, fieldsToClone, targetGroup);

        });
        return targetGroup.isEmpty()
                ? Optional.empty()
                : Optional.of(targetGroup);
    }

    private static JsonObject getLocalFieldsToClone(DnpContextRx context, String fieldName, Object clonableFields) {
        if (clonableFields instanceof JsonObject
                && ((JsonObject) clonableFields).containsKey(fieldName)) {
            Object fieldValue = ((JsonObject) clonableFields).getValue(fieldName);
            return new JsonObject().put(fieldName, fieldValue);
        }
        return new JsonObject();
    }

    private Optional<JsonArray> cloneCollection(
            DnpContextRx context, String fieldName, String cloneAction,
            RFTExtField rftExtField, JsonObject fieldsToClone, JsonArray localSourceObj) {

        if (StringUtils.equals(cloneAction, "DO_NOT_CLONE")) {
            return Optional.of(new JsonArray());
        }

        // considered LIST and TABLE. Potential enhancement to support SET and MAP
        List<JsonObject> targetCollection = new ArrayList<>();
        var collectionSchema = rftExtField.getFields().values().stream().findFirst();
        if (collectionSchema.isEmpty()) {
            return Optional.of(new JsonArray());
        }

        var groupClonableFields = Optional.ofNullable(fieldsToClone)
                .map(input -> input.getValue(fieldName));
        if (StringUtils.equals(cloneAction, "USER_CLONABLE") && groupClonableFields.isEmpty()) {
            return Optional.empty();
        }
        var collection = collectionSchema.get();
        if (StringUtils.equals(collection.getTlFieldType().getFieldType(), "rftGroup")) {
            List<Map<String, Object>> listOfSourceObjCollection = localSourceObj.getList();
            var collectionSize = listOfSourceObjCollection.size();
            for (int i = 0; i < collectionSize; i++) {
                Map<String, Object> sourceObjectItem = listOfSourceObjCollection.get(i);
                var targetJsonObject = new JsonObject();
                collection.getFields()
                        .forEach((itemName, itemField) -> {
                            var parentObjectForLocal = new JsonObject();
                            var localFieldsToClone = groupClonableFields
                                    .map(clonableFields -> getLocalFieldsToClone(context, itemName, clonableFields))
                                    .orElse(new JsonObject());
                            sourceObjectItem
                                    .forEach((key, value) -> parentObjectForLocal.put(key, value));
                            cloneForFieldType(context,
                                    parentObjectForLocal, itemName, itemField, localFieldsToClone, targetJsonObject);
                        });
                targetCollection.add(targetJsonObject);
            }
            return Optional.of(new JsonArray(targetCollection));
        } else {
            return Optional.of(localSourceObj);
        }
    }

    public static class AdditionalInput {
        JsonObject fieldInput;
        JsonObject fieldsToClone;

        public AdditionalInput() {
            this.fieldInput = new JsonObject();;
            this.fieldsToClone =  new JsonObject();
        }

        public AdditionalInput(JsonObject fieldInput, JsonObject fieldsToClone) {
            this.fieldInput = fieldInput;
            this.fieldsToClone = fieldsToClone;
        }

        public JsonObject getFieldsToClone() {
            return fieldsToClone;
        }

        public JsonObject getFieldInput() {
            return fieldInput;
        }
    }

    static Try<AdditionalInput> parseAdditionalInput(DnpContextRx context, GenericTLObject event) {
        String additionalInputStr = (String) event.get("additionalInput");
        if (StringUtils.isEmpty(additionalInputStr)) {
            return Try.success(new AdditionalInput());
        }
        return JsonObject.fromJson(additionalInputStr)
                .map(additionalInput -> {
                    // Parse fieldInput
                    var fieldInputStr = additionalInput.getString("fieldInput");
                    Map<String, Object> inputDotNotatedFields = new HashMap<>();
                    var fieldInputs = JsonObject.fromJson(fieldInputStr)
                            .onFailure(ex -> context.log().error("Error parsing fieldInput", ex))
                            .orElse(new JsonObject());
                    fieldInputs.stream()
                            .forEach(entry ->
                                    inputDotNotatedFields.put(entry.getKey(), entry.getValue()));
                    // Convert fieldInput to hierarchical JSON
                    var fieldInput = convertDotNotationToJson(context, inputDotNotatedFields);

                    // Parse fieldsToClone
                    Map<String, Object> clonableDotNotatedFields = new HashMap<>();
                    JsonArray fieldsToClone = JsonArray.fromJson(additionalInput.getString("fieldsToClone"))
                            .onFailure(ex -> context.log().error("Error parsing fieldsToClone", ex))
                            .orElse(new JsonArray());
                    fieldsToClone
                            .forEach(fieldToClone -> clonableDotNotatedFields
                                    .put((String) fieldToClone, new JsonObject()));
                    var clonableFields = convertDotNotationToJson(context, clonableDotNotatedFields);
                    context.log().debug("Field input json: {}", fieldInput);
                    context.log().debug("Clonable Field json: {}", fieldInput);

                    return new AdditionalInput(fieldInput, clonableFields);
                })
                .onFailure(ex -> context.log().error("Error parsing additionalInput", ex));
    }

    private static JsonObject convertDotNotationToJson(DnpContextRx context, Map<String, Object> dotNotatedMap) {
        JsonObject result = new JsonObject();
        for (Map.Entry<String, Object> entry : dotNotatedMap.entrySet()) {
            String field = entry.getKey();
            Object value = entry.getValue();
            String[] parts = field.split("\\.");
            JsonObject current = result;
            for (int i = 0; i < parts.length - 1; i++) {
                String part = parts[i];
                if (StringUtils.equals(part, "*")) {
                    continue;
                }
                if (!current.containsKey(part)) {
                    current.put(part, new JsonObject());
                }
                current = current.getJsonObject(part);
            }
            var lastPart = parts[parts.length - 1];
            if (!current.containsKey(lastPart)) {
                current.put(lastPart, value);
            }
        }
        return result;
    }
}