package com.tracelink.dnp.sdk.context.worldview.request;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteOptions;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.api.TLDBWriteBatch;
import com.tracelink.wv.client.api.TLDBWriteOptions;
import com.tracelink.wv.client.database.TLDBWriteBatchImpl;
import com.tracelink.wv.utils.common.util.Guid;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import com.tracelink.wv.utils.factgen.FactGenerator;
import org.apache.commons.collections4.map.HashedMap;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.tracelink.wv.utils.common.util.WorldviewDatabaseUtils.toEffectiveKey;

public class WriteBatchImpl implements WriteBatch {
    private static final TLDBWriteOptions DEFAULT_WV_OPTION = new TLDBWriteOptions();
    private Map<String, TLDBWriteOptions> deleteMap;
    private Map<FactGenerator.Action, List<String>> jsonMap;
    private TLDBWriteBatch batch;
    private ContextLogger contextLogger ;

    /**
     * init WriteBatchImpl
     * @param contextLogger logger
     */
    public WriteBatchImpl(ContextLogger contextLogger) {
        batch = new TLDBWriteBatchImpl();
        deleteMap = new HashMap<>();
        jsonMap = new HashedMap<>();
        this.contextLogger = contextLogger;
    }

    public Map<FactGenerator.Action, List<String>> getJsonMap() {
        return jsonMap;
    }

    @Override
    public Try<WriteBatch> create(String json) {
        String modifiedJson = addToBatchJsonMap(FactGenerator.Action.CREATE, json);
        return batch.create(modifiedJson, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> create(String json, WriteOptions writeOptions) {
        String modifiedJson = addToBatchJsonMap(FactGenerator.Action.CREATE, json);
        return batch.create(modifiedJson, toTLDBWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> create(List<String> list) {
        List<String> modifiedJsonList = addToBatchJsonMap(FactGenerator.Action.CREATE, list);
        return batch.create(modifiedJsonList, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> create(List<String> list, WriteOptions writeOptions) {
        List<String> modifiedJsonList = addToBatchJsonMap(FactGenerator.Action.CREATE, list);
        return batch.create(modifiedJsonList, toTLDBWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> update(String json) {
        addToBatchJsonMap(FactGenerator.Action.UPDATE, json);
        return batch.update(json, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> update(String json, WriteOptions writeOptions) {
        addToBatchJsonMap(FactGenerator.Action.UPDATE, json);
        return batch.update(json, toTLDBWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> update(List<String> list) {
        addToBatchJsonMap(FactGenerator.Action.UPDATE, list);
        return batch.update(list, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> update(List<String> list, WriteOptions writeOptions) {
        addToBatchJsonMap(FactGenerator.Action.UPDATE, list);
        return batch.update(list, toTLDBWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> save(String json) {
        addToBatchJsonMap(FactGenerator.Action.UPDATE, json);
        return batch.save(json, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> save(String json, WriteOptions writeOptions) {
        addToBatchJsonMap(FactGenerator.Action.UPDATE, json);
        return batch.save(json, toTLDBWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> save(List<String> list) {
        addToBatchJsonMap(FactGenerator.Action.UPDATE, list);
        return batch.save(list, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> save(List<String> list, WriteOptions writeOptions) {
        addToBatchJsonMap(FactGenerator.Action.UPDATE, list);
        return batch.save(list, toTLDBWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> delete(String key) {
        return delete(Lists.newArrayList(key), DEFAULT_WV_OPTION);
    }

    @Override
    public Try<WriteBatch> delete(String key, WriteOptions writeOptions) {
        return delete(Lists.newArrayList(key), toTLDBWriteOptions(writeOptions));
    }

    @Override
    public Try<WriteBatch> delete(List<String> list) {
        return delete(list, DEFAULT_WV_OPTION);
    }

    @Override
    public Try<WriteBatch> delete(List<String> list, WriteOptions writeOptions) {
        return delete(list, toTLDBWriteOptions(writeOptions));
    }

    private Try<WriteBatch> delete(List<String> list, TLDBWriteOptions tldbWriteOptions) {
        addToBatchJsonMap(FactGenerator.Action.DELETE, list);
        return Try.ofNullable(list)
                .map(
                        deleteKeyList -> {
                            deleteKeyList.forEach(deleteKey -> deleteMap.put(deleteKey, tldbWriteOptions));
                            return deleteKeyList;
                        })
                .map(deleteKeyList -> this);
    }

    private static TLDBWriteOptions toTLDBWriteOptions(WriteOptions options) {
        TLDBWriteOptions wvOptions = new TLDBWriteOptions();
        wvOptions.setSkipVerChk(options.isSkipVerChk());
        wvOptions.setCreateIfNotExist(options.isCreateIfNotExist());
        return wvOptions;
    }

    public TLDBWriteBatch toTLDBWriteBatch() {
        addDeleteKeys2Batch();
        return batch;
    }

    private void addDeleteKeys2Batch() {
        deleteMap.forEach((deleteKey, options) -> batch.delete(toEffectiveKey(deleteKey), options));
        deleteMap.clear();
    }

    private List<String> addToBatchJsonMap(FactGenerator.Action type, List<String> jsons) {
        List<String> modifiedJsons = jsons;
        if (type.equals(FactGenerator.Action.CREATE)) {
            modifiedJsons = jsons.stream().map(this::injectIdInJson).collect(Collectors.toList());
        }
        if (!jsonMap.containsKey(type)) {
            jsonMap.put(type, new ArrayList<>());
        }
        jsonMap.get(type).addAll(modifiedJsons);
        return modifiedJsons;
    }

    private String addToBatchJsonMap(FactGenerator.Action type, String json) {
        String modifiedJson = json;
        if (type.equals(FactGenerator.Action.CREATE)) {
            modifiedJson = injectIdInJson(json);
        }
        if (!jsonMap.containsKey(type)) {
            jsonMap.put(type, new ArrayList<>());
        }
        jsonMap.get(type).add(modifiedJson);
        return modifiedJson;
    }

    private String injectIdInJson(String json) {
        return JsonObject.fromJson(json)
                .map(obj -> {
                    if (!obj.containsKey(JsonAttributes.ID)) {
                        obj.put(JsonAttributes.ID, Guid.type1());
                    }
                    return obj;
                })
                .map(JsonObject::toString)
                .getOrElseGet(ex -> {
                    contextLogger.error("WriteBatchImpl : injectIdInJson failed.", ex);
                    return null;
                });
    }
}
