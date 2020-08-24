package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.ElasticSearchClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.tldb.ESTypeEnum;
import com.tracelink.dnp.sdk.context.worldview.ElasticSearchValidationException;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticSearchValidationResult;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.reactivex.Single;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestHighLevelClient;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.List;
import java.util.Collections;
import java.util.stream.Collectors;

/**
 * An Elasticsearch client reactive based api.
 */
public class ElasticSearchClientRxImpl implements ElasticSearchClientRx {
    private final static boolean ENABLE_SCHEMA_VALIDATION = false;
    private final RestHighLevelClient restHighLevelClient;
    private final EventHeaders eventHeaders;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final SchemaValidator schemaValidator;

    /**
     * Constructor with ES high level client
     * @param restHighLevelClient the client to use for interacting w/ elasticsearch
     */
    public ElasticSearchClientRxImpl(EventHeaders eventHeaders, SchemaValidator schemaValidator, RestHighLevelClient restHighLevelClient) {
        this.eventHeaders = eventHeaders;
        this.schemaValidator = schemaValidator;
        this.restHighLevelClient = restHighLevelClient;
    }

    public boolean isEnableSchemaValidation() {
        return ENABLE_SCHEMA_VALIDATION;
    }

    /**
     * This method validates (phase 1) and then indexes(phase 2) each document in the supplied payload.
     * <p/>
     * <b>Validation</b>
     * <p/>
     * Validation is an "all or nothing" process. If 1 or more document(s) fail validation, an onError event will
     * be triggered and none of the documents will move to the indexing phase. The thrown Exception will contain a
     * list of the documents that failed validation as well as the reason for failure.
     * Validation consists of the following parts:
     * Part 1: Ensure all document(s) in the payload can be converted to JsonObject(s).
     * Part 2: Ensure each document in the payload has a schemaId and that the schema is loaded.
     * Part 3: Ensure that each document passes schema validation.
     * <p/>
     * Assuming all documents pass validation, the entire payload is sent to elasticsearch in a BulkRequest.
     * If this BulkRequest is successfully transmitted, the returned Single is an elasticsearch BulkResponse.
     * Any exception that occurs while converting this payload to a BulkRequest or while sending the BulkRequest
     * will trigger an OnError.
     *
     * @param indexType type of ES index to write to
     * @param payload   list of json documents (each as String), to be indexed
     * @return A Single {@link BulkResponse} object containing the information
     * returned by Amazon elasticsearch for the index request.
     */
    public Single<BulkResponse> index(ESTypeEnum indexType, List<String> payload, ContextLogger logger) {
        return Try.of(() -> {
            BulkRequest request = new BulkRequest();
            Map<Boolean, List<ElasticSearchValidationResult>> toJson = payload.stream().map(s -> {
                return this.validateDoc(s);
            })
                    .collect(Collectors.partitioningBy(vr -> vr.getResult().isSuccess()));

            List<ElasticSearchValidationResult> successes = toJson.getOrDefault(Boolean.TRUE, Collections.emptyList());
            List<ElasticSearchValidationResult> failures = toJson.getOrDefault(Boolean.FALSE, Collections.emptyList());

            if (failures.size() > 0) {
                throw new ElasticSearchValidationException("unable to validate 1 or more supplied docs", failures);
            }

            successes.stream().map(s -> s.getResult().get().getMap())
                    .map(mitem -> toIndexRequest(getIndexByType(indexType), mitem))
                    .forEachOrdered(request::add);
            return restHighLevelClient.bulk(request, RequestOptions.DEFAULT);
        }).toSingle();
    }

    /**
     * Converts the supplied Map document into an Elasticsearch IndexRequest object.
     * If exists, the id in the document will be used as part of the Elasticsearch unique identifier (eg. the _id)
     * TODO: determine what other pieces of data are used to construct this id
     *
     * @param indexName
     * @param doc
     * @return the IndexRequest
     */
    private IndexRequest toIndexRequest(String indexName, Map<String, Object> doc) {
        String indexType = "_doc";
        if (doc.containsKey("id")) {
            // TODO: Remove indexType once we upgrade localstack to use ElasticSearch 7.x
            return new IndexRequest(indexName, indexType)
                    .source(doc)
                    .id((String) doc.get("id"))
                    .opType(DocWriteRequest.OpType.INDEX);
        } else {
            //without an id, every doc is added as a new record - eg. no updates
            // TODO: Remove indexType once we upgrade localstack to use ElasticSearch 7.x
            return new IndexRequest(indexName, indexType)
                    .source(doc)
                    .opType(DocWriteRequest.OpType.INDEX);
        }
    }

    private ElasticSearchValidationResult validateDoc(String doc) {
        try {
            Try<JsonObject> jsonObject = JsonObject.fromJson(doc);
            if (jsonObject.isFailure()) {
                return new ElasticSearchValidationResult(doc, jsonObject);
            }
            if (!jsonObject.get().containsKey("schemaId")) {
                throw new NoSuchFieldException("field schemaId not found");
            }
            schemaValidator.validateData(jsonObject.get().getString("schemaId"), doc);
            return new ElasticSearchValidationResult(doc, jsonObject);
        } catch (Throwable t) {
            return new ElasticSearchValidationResult(doc, Try.failure(t));
        }
    }

    /**
     * Performs schema validation against the supplied list of json Strings
     * Each string is expected to contain a "schemaId" field.
     * This field will be used to lookup the schema against which to validate.
     *
     * @param documentList The list of documents to validate
     * @return a list of validationResults.
     */
    public final List<ElasticSearchValidationResult> validateDocs(List<String> documentList) {
        return documentList.stream()
                .map(this::validateDoc)
                .collect(Collectors.toList());
    }

    @Override
    public Single<BulkResponse> update(ESTypeEnum indexType, List<String> payload, ContextLogger contextLogger) {
        return null;
    }

    @Override
    public Single<BulkResponse> upsert(ESTypeEnum indexType, List<String> payload, ContextLogger contextLogger) {
        return null;
    }

    /**
     * @param indexType type of ES index to write to
     * @param keys      document id to be retrieved
     * @return A Try {@link Response} object containing the information
     * returned by Elasticsearch.
     */
    public Single<Response> get(ESTypeEnum indexType, List<String> keys, ContextLogger contextLogger) {

        return Try.of(() -> {
            String schemaName = "employee";
            JsonObject query = JsonObject.of(
                    Map.of("query", schemaName + ".\\*:(" + String.join(" OR ", keys) + ")"
                    ));
            JsonObject queryString = JsonObject.of(Map.of("query_string", query));
            String requestBody = JsonObject.of(Map.of("query", queryString)).toString();

            Request request = new Request(
                    "GET",
                    "/_search");
            request.setJsonEntity(requestBody);
            return restHighLevelClient.getLowLevelClient().performRequest(request);
        }).toSingle();

    }

    /**
     * @param indexType type of ES index to write to
     * @param keys      document id to be retrieved
     * @return A Try {@link Response} object containing the information
     * returned by Elasticsearch.
     */
    public Single<Response> delete(ESTypeEnum indexType, List<String> keys, ContextLogger contextLogger) {
        return Try.of(() -> {
            String schemaName = "employee";
            JsonObject query = JsonObject.of(
                    Map.of("query", schemaName + ".\\*:(" + String.join(" OR ", keys) + ")"
                    ));
            JsonObject queryString = JsonObject.of(Map.of("query_string", query));
            String requestBody = JsonObject.of(Map.of("query", queryString)).toString();

            Request request = new Request(
                    "POST",
                    String.format("/%s/_delete_by_query", getIndexByType(indexType)));
            request.setJsonEntity(requestBody);
            return restHighLevelClient.getLowLevelClient().performRequest(request);
        }).toSingle();
    }

    @Override
    public Single<Response> search(ESTypeEnum indexType, QueryObject queryObject, ContextLogger contextLogger) {
        return Try.of(() -> {
            JsonObject query = JsonObject.of(
                    Map.of("query",  "data.\\*:(" + queryObject.getQueryString() + ") AND "
                            + "schemaId:\"" + queryObject.getSchemaId() + "\""
                    ));
            JsonObject queryString = JsonObject.of(Map.of("query_string", query));
            String requestBody = JsonObject.of(Map.of("query", queryString)).toString();

            Request request = new Request(
                    "GET",
                    String.format("/%s/_search", getIndexByType(indexType)));
            request.setJsonEntity(requestBody);
            return restHighLevelClient.getLowLevelClient().performRequest(request);
        }).toSingle();
    }

    private String getIndexByType(ESTypeEnum indexType) {
        switch (indexType) {
            case MUTABLE:
                return "mutable";
            case WRITE_ONCE:
                return "write_once";
            default:
                return "mutable";
        }
    }


}
