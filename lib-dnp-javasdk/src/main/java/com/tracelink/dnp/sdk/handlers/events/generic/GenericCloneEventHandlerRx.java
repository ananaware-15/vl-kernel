package com.tracelink.dnp.sdk.handlers.events.generic;

import com.fasterxml.jackson.databind.JsonNode;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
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
        var readSource = Try.ofNullable(event.get("id"))
                .mapException(ex -> new IllegalArgumentException("'id' missing"))
                .toSingle()
                .map(Object::toString)
                .flatMap(id -> wvClient.read(id, schemaId))
                .map(Json::decodeValue)
                .doOnError(ex -> logError(context, ex));
        var logger = context.log();
        var schemaIdAndSubTypes = List.of(Pair.of(schemaId, EMPTY));
        var solutionId = context.solution().id();
        Single<Map<String, TLROTSchemaInfoCache.ROTSchemaInfo>> readSchema = TLRedisClientRegistry.getProvider()
                .getClient()
                .flatMap(redisClient ->
                    new TLROTSchemaInfoCache(logger)
                            .getROTSchemaInfo(solutionId, schemaIdAndSubTypes, redisClient, logger));

        var processing = readSource
                .flatMap(sourceObject -> readSchema
                        .map(schemaMap -> cloneObject(context, schemaMap, sourceObject)))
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

    private GenericTLObject cloneObject(DnpContextRx context,
                                        Map<String, TLROTSchemaInfoCache.ROTSchemaInfo> schemaMap,
                                        Object sourceObject) {
        var source = (JsonObject) sourceObject;
        JsonObject clonedObject = new JsonObject();
        context.log().info("Total schemas found: {}", schemaMap.size());
        //TODO considering one schema to avoid confusion for now
        var schemaInfoOptional = schemaMap.values().stream().findFirst();
        var schema = schemaInfoOptional.get();
        // Map<String, JsonNode> fieldRuleMap = schema.getFieldRule();
        Map<String, JsonNode> fieldTypeMap = schema.getFieldType();
        fieldTypeMap
                .forEach((fieldName, fieldTypeJson) -> {
                    // var fieldRule = fieldRuleMap.get(fieldName);
                    String typeOfField = fieldTypeJson.get("fieldType").asText();
                    Object localSourceObj = source.getValue(fieldName);
                    cloneForFieldType(localSourceObj, fieldTypeJson, clonedObject, fieldName, typeOfField);
                });
        return Json.decodeValue(clonedObject.toString(), GenericTLObject.class);
    }

    private void cloneForFieldType(Object localSourceObj, JsonNode localFieldSchema,
                                   Object targetCloneObject, String fieldName, String fieldType) {
        var fieldProperties = localFieldSchema.get("ftProperties");
        String cloneAction = Optional.ofNullable(fieldProperties)
                .map(props -> props.get("cloneAction")
                        .asText("DO_NOT_CLONE"))
                .orElse("DO_NOT_CLONE");
        switch (fieldType) {
            case "rftGroup":
                cloneGroup(fieldName, cloneAction, localSourceObj, localFieldSchema, targetCloneObject);
                break;
            case "rftCollection":
                cloneCollection(fieldName, cloneAction, (JsonObject) localSourceObj,
                        localFieldSchema, (JsonObject) targetCloneObject);
                break;
            default:
                cloneFieldForAction((JsonObject) localSourceObj, fieldName,
                        localFieldSchema, cloneAction, (JsonObject) targetCloneObject);
                break;
        }
    }

    private static void cloneFieldForAction(JsonObject sourceObject, String fieldName, JsonNode fieldTypeJson,
                                            String cloneAction, JsonObject clonedObject) {
        switch (cloneAction) {
            case "CLONE":
                cloneField(sourceObject, clonedObject, fieldName);
                break;
            case "USER_INPUT":
                break;
            case "USER_CLONABLE":
                break;
            case "DO_NOT_CLONE":
            default:
                // Apply default value if defined
                clonedObject.put(fieldName, fieldTypeJson.get("ftProperties").get("defaultValue"));
                break;
        }
    }

    private static void cloneField(JsonObject source, JsonObject target, String fieldName) {
        if (source.containsKey(fieldName)) {
            target.put(fieldName, source.getValue(fieldName));
        }
    }

    private void cloneGroup(String groupName, String cloneAction,
                            Object localSource, JsonNode localSchema, Object clonedParentObject) {
        if (StringUtils.equals(cloneAction, "DO_NOT_CLONE")) {
            return;
        }
        JsonObject sourceObj = (JsonObject) localSource;
        if (sourceObj.containsKey(groupName)) {
            Object sourceGroupObj = sourceObj.getValue(groupName);
            var targetGroup = new JsonObject();
            //TODO need recursive operation to clone fields of group(could be collections or simple fields or groups again)
            /*localSchema.forEach(entry -> {
                localSchema.get(entry.)
                cloneForFieldType(sourceGroupObj, entry.getKey(), localTarget, entry.getKey());
            });
             */
            ((JsonObject) clonedParentObject).put(groupName, targetGroup);
        }
    }

    private void cloneCollection(String collectionName,
                                 String cloneAction, JsonObject source, JsonNode localSchema, JsonObject target) {
        //TODO handle case where collection is of group/typeDef
        if (StringUtils.equals(cloneAction, "DO_NOT_CLONE")) {
            target.put(collectionName, new JsonArray());
            return;
        }
        if (source.containsKey(collectionName)) {
            Object sourceCollectionObj = source.getValue(collectionName);
            if (sourceCollectionObj instanceof JsonArray) {
                JsonArray sourceCollection = (JsonArray) sourceCollectionObj;
                List<Object> targetCollection = new ArrayList<>();

                for (Object item : sourceCollection) {
                    if (item instanceof JsonObject) {
                        JsonObject sourceItem = (JsonObject) item;
                        GenericTLObject targetItem = new GenericTLObject();
                        sourceItem.forEach(entry -> targetItem.put(entry.getKey(), entry.getValue()));
                        targetCollection.add(targetItem);
                    } else {
                        targetCollection.add(item);
                    }
                }

                target.put(collectionName, new JsonArray(targetCollection));
            }
        } else {
            target.put(collectionName, new JsonArray());
        }
    }

    /*
    private static void extracted(Single<Map<String, TLROTSchemaInfoCache.ROTSchemaInfo>> readSchema) {
        var processing = readSchema
                .flatMap(schemaMap -> {
                    schemaMap.forEach((schemaId, schema) -> {
                        var fieldRuleMap = schema.getFieldRule();
                        var fieldTypeMap = schema.getFieldRule();
                        fieldTypeMap.entrySet().parallelStream()
                                .map(fieldType -> {
                                   var fieldRule = fieldRuleMap.get(fieldType);
                                   var fieldTypeJson = fieldType.getValue();
                                   String cloneAtion = fieldTypeJson.get("ftProperties").get("cloneAction").asText();
                                   var typeOfField = fieldTypeJson.get("fieldType");
                                   // cloneAction null then consider as doNotClone
                                   // if doNotClone & check-copy default
                                   // copy if clone
                                   // rftGroup fieldType means group
                                   // rtfCollection

                                    return null;
                                });
                    });
                    return Single.just("");
                });
    }
     */
}
