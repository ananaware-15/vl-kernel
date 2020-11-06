package com.tracelink.dnp.sdk.handlers.events.generic;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.Option;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.models.ContentBrowserObject;
import com.tracelink.dnp.sdk.handlers.events.js.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static java.lang.String.format;

public class GenericBrowseEventHandlerRx extends GenericEventHandlerRx {

    private final String objectType;

    /**
     * Construct a new GenericCreateEventHandlerRx.
     *
     * @param dataObject - Data object name
     */
    public GenericBrowseEventHandlerRx(String dataObject) {
        super(dataObject, DataObjectEventType.BROWSE);

        String[] parts = dataObject.split(":");
        this.objectType = parts.length > 1 ? parts[1] : parts[0];
    }

    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {
        var wvClient = new WvClientRx(context);
        return wvClient.queryAll(schemaId, dataObject)
                .flatMap(this::handleResponse)
                .doOnError(ex -> logError(context, ex));
    }

    private Single<GenericTLObject> handleResponse(ReadResult readResult) {
        return Single.fromCallable(readResult::documents)
                .flatMap(this::convertDocuments)
                .map(this::createBrowserObject)
                .flatMap(this::createResult);
    }

    private Single<List<Object>> convertDocuments(List<? extends ReadResultEntry> documents) {
        var jsonPathConfig = Configuration.defaultConfiguration().addOptions(Option.DEFAULT_PATH_LEAF_TO_NULL);

        return Single.fromCallable(() ->
                documents.stream()
                        .map(ReadResultEntry::payload)
                        .filter(Optional::isPresent)
                        .map(Optional::get)
                        .map(payload -> getAttributes(payload, jsonPathConfig))
                        .sorted((map1, map2) -> {
                            String field1 = ((ContentBrowserObject.Attribute) map1.get("1")).getText();
                            String field2 = ((ContentBrowserObject.Attribute) map2.get("1")).getText();
                            return field1.compareTo(field2);
                        })
                        .collect(Collectors.toList()));
    }

    private ContentBrowserObject createBrowserObject(List<Object> data) {
        var screenBar = new ContentBrowserObject.ScreenBar()
                .withDisplayName(objectType)
                .withOperations(Lists.newArrayList(new ContentBrowserObject.Operation()
                        .withDisplayOrder(1)
                        .withName("Create")
                        .withIcon("mdiPlus")
                        .withRoute("create?objectType=" + objectType)));

        var objectTable = new ContentBrowserObject.ObjectTable().withData(data);
        objectTable.setColumnDefs(Lists.newArrayList(
                new ContentBrowserObject.ColumnDef().withLabel("id"),
                new ContentBrowserObject.ColumnDef().withLabel("Actions")));

        return new ContentBrowserObject()
                .withScreenBar(screenBar)
                .withObjectTable(objectTable);
    }

    private Single<GenericTLObject> createResult(ContentBrowserObject browserObject) {
        return Single.fromCallable(() -> Json.encode(browserObject).orElse(""))
                .map(result -> new GenericTLObject().with("result", result));
    }

    private Map<String, Object> getAttributes(String payload, Configuration jsonPathConfig) {
        com.jayway.jsonpath.ReadContext ctx = JsonPath.using(jsonPathConfig).parse(payload);
        String id = Try.of(() -> ctx.read("$.id", String.class)).orElse("");

        Map<String, Object> output = Maps.newHashMap();
        output.put("1", new ContentBrowserObject.Attribute(id));
        output.put("2", getActions(id));
        return output;
    }

    private List<ContentBrowserObject.Action> getActions(String id) {
        return Lists.newArrayList(
                new ContentBrowserObject.Action()
                        .withLink("View Details")
                        .withRoute(format("viewdetails?objectType=" + objectType + "&id=%s", id)),
                new ContentBrowserObject.Action()
                        .withLink("Edit")
                        .withRoute(format("update?objectType=" + objectType + "&id=%s&ismodal=true", id)),
                new ContentBrowserObject.Action()
                        .withLink("Delete")
                        .withRoute(format("delete?objectType=" + objectType + "&id=%s&ismodal=true", id)));
    }
}
