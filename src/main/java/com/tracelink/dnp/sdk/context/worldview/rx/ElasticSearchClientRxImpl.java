package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.ElasticSearchClient;
import com.tracelink.dnp.api.context.worldview.tldb.ESIndexEnumType;
import com.tracelink.dnp.sdk.context.worldview.EsSchemaValidationException;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewValidationResult;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.Schema;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.util.json.JsonUtils;
import io.reactivex.Single;
import io.reactivex.SingleEmitter;
import io.reactivex.SingleOnSubscribe;
import org.apache.commons.lang3.tuple.Pair;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestHighLevelClient;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static java.util.stream.Collectors.toList;

/**
 * An Elasticsearch client reactive based api.
 */
public class ElasticSearchClientRxImpl implements ElasticSearchClient {
    private final static boolean ENABLE_SCHEMA_VALIDATION = false;
    private final RestHighLevelClient restHighLevelClient;
    private final EventHeaders eventHeaders;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private SchemaValidator schemaValidator = new SchemaValidator();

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

    //package private - remove once we solidify how SchemaValidator should be supplied to this api.
    void setSchemaValidator(SchemaValidator schemaValidator) {
        this.schemaValidator = schemaValidator;
    }

    /**
     * This method attempts to validate and then index each JsonNode in the supplied payload.
     * First, all JsonNode(s) in the payload are passed through schema validation. The validation
     * is performed against each document in the payload. Note that validation is an "all or nothing" process.
     * If 1 or more document(s) fail validation, an onError event will be triggered and none of the
     * documents will be sent to Elasticsearch. The Exception will contain a list of the documents
     * that failed validation as well as the reason for failure.
     *
     * @param indexType type of ES index to write to
     * @param payload   list of json documents, as JsonNode, to be indexed
     * @return A Single {@link BulkResponse} object containing the information
     *     returned by Amazon elasticsearch for the index request.
     */
    public Single<BulkResponse> index(ESIndexEnumType indexType, List<JsonNode> payload, ContextLogger logger) {
        BulkRequest request = new BulkRequest();

        return Single.create( emitter -> {
            try {
                if (ENABLE_SCHEMA_VALIDATION) {
                    List<WorldviewValidationResult> failures = validateDocs(payload);
                    if (failures.size() > 0) {
                        throw new EsSchemaValidationException("1 or more documents failed schema validation", failures);
                    }
                }
                payload.stream().map( item -> objectMapper.convertValue(item, new TypeReference<Map<String, Object>>(){}) )
                        .map( mitem -> toIndexRequest(getIndexByType(indexType), mitem) )
                        .forEachOrdered(request::add);
                BulkResponse bulkResponse = restHighLevelClient.bulk(request, RequestOptions.DEFAULT);
                emitter.onSuccess(bulkResponse);
            } catch (Throwable t) {
                emitter.onError(t);
            }
        } );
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
        if (doc.containsKey("id")) {
            return new IndexRequest(indexName)
                    .source(doc)
                    .id((String) doc.get("id"))
                    .opType(DocWriteRequest.OpType.INDEX);
        } else {
            //without an id, every doc is added as a new record - eg. no updates
            return new IndexRequest(indexName)
                    .source(doc)
                    .opType(DocWriteRequest.OpType.INDEX);
        }
    }

    /**
     * validates a single JsonNode using the schemaId specified in the node itself.
     */
    private WorldviewValidationResult validateDoc(JsonNode doc) {
        try {
            if (!doc.has("schemaId")) {
                throw new NoSuchFieldException("schemaId not found in the document");
            }
            schemaValidator.validateData(doc.get("schemaId").asText(), doc.toString());
            return new WorldviewValidationResult(doc, Try.success(doc));
        } catch (Throwable t) {
            return new WorldviewValidationResult(doc, Try.failure(t));
        }
    }

    /**
     * Performs schema validation against the supplied list of JsonNode.
     * Each JsonNode is expected to contain a "schemaId" field.
     * This field will be used to lookup the schema against which to validate.
     *
     * @param documentList The list of JsonNode to index
     * @return a list of validationResults for those documents that failed validation. An empty list indicates
     * no items failed validation.
     */
    public final List<WorldviewValidationResult> validateDocs(List<JsonNode> documentList) {
        List<WorldviewValidationResult> failures =
                documentList.stream()
                        .map(this::validateDoc)
                        .filter(vr -> vr.getResult().isFailure())
                        .collect(Collectors.toList());
        return failures;
    }

    /**
     * @param indexType type of ES index to write to
     * @param keys      document id to be retrieved
     * @return A Try {@link Response} object containing the information
     *     returned by Elasticsearch.
     */
    public Single<Response> get(ESIndexEnumType indexType, List<String> keys) {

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
     *     returned by Elasticsearch.
     */
    public Try<Response> delete(ESIndexEnumType indexType, List<String> keys) {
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

    private String getIndexByType(ESIndexEnumType indexType) {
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
