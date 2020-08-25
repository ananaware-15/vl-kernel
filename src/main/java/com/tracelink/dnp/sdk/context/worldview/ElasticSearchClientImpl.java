package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.ElasticSearchClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.tldb.ESTypeEnum;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticSearchValidationResult;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.SchemaValidator;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestHighLevelClient;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class ElasticSearchClientImpl implements ElasticSearchClient {

    private final EventHeaders eventHeaders;
    private final RestHighLevelClient restHighLevelClient;
    private final SchemaValidator schemaValidator;

    /**
     * @param eventHeaders eventHeaders
     * @param schemaValidator schemaValidator
     * @param restHighLevelClient restHighLevelClient to use to communicate with ES
     */
    public ElasticSearchClientImpl(EventHeaders eventHeaders,
                                   SchemaValidator schemaValidator,
                                   RestHighLevelClient restHighLevelClient) {
        this.eventHeaders = eventHeaders;
        this.restHighLevelClient = restHighLevelClient;
        this.schemaValidator = schemaValidator;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<BulkResponse> index(ESTypeEnum indexType, List<String> payload, ContextLogger logger) {
        return Try.of(() -> {
            BulkRequest request = new BulkRequest();

            Map<Boolean, List<ElasticSearchValidationResult>> toJson = payload.stream().map(this::validateDoc)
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
        });
    }

    /**
     * Converts the supplied Map document into an Elasticsearch IndexRequest object.
     * If exists, the id in the document will be used as part of the Elasticsearch unique identifier (eg. the _id)
     * TODO: determine what other pieces of data are used to construct this id
     *
     * @param indexName the name of the index
     * @param doc the doc to index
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
     * {@inheritDoc}
     */
    @Override
    public Try<BulkResponse> update(ESTypeEnum esTypeEnum, List<String> list, ContextLogger contextLogger) {
        return null;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<BulkResponse> upsert(ESTypeEnum esTypeEnum, List<String> list, ContextLogger contextLogger) {
        return null;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<Response> get(ESTypeEnum indexType, List<String> keys, ContextLogger contextLogger) {
        return Try.of(() -> {
            String schemaName = "employee";
            JsonObject query = JsonObject.of(
                    Map.of("query", schemaName + ".\\*:(" + String.join(" OR ", keys) + ")"
                    ));
            JsonObject queryString = JsonObject.of(Map.of("query_string", query));
            String requestBody = JsonObject.of(Map.of("query", queryString)).toString();

            Request request = new Request(
                    "GET",
                    String.format("/%s/_search", getIndexByType(indexType)));
            request.setJsonEntity(requestBody);
            return restHighLevelClient.getLowLevelClient().performRequest(request);
        });

    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<Response> delete(ESTypeEnum indexType, List<String> keys, ContextLogger contextLogger) {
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
        });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<Response> search(ESTypeEnum indexType,
                                QueryObject queryObject,
                                ContextLogger contextLogger) {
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
        });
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
