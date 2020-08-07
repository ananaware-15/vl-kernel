package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.worldview.ElasticSearchClient;
import com.tracelink.dnp.api.context.worldview.tldb.ESIndexEnumType;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.firehose.FirehoseAsyncClient;
import software.amazon.awssdk.services.firehose.FirehoseClient;
import software.amazon.awssdk.services.firehose.model.PutRecordBatchResponse;
import software.amazon.awssdk.services.firehose.model.Record;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

public class ElasticSearchClientRxImpl implements ElasticSearchClient {

    private final RestClient elasticsearchRestClient;
    private final FirehoseAsyncClient firehoseAsyncClient;

    public ElasticSearchClientRxImpl(RestClient elasticsearchRestClient, FirehoseAsyncClient firehoseAsyncClient) {
        this.elasticsearchRestClient = elasticsearchRestClient;
        this.firehoseAsyncClient = firehoseAsyncClient;
    }

    /**
     * @param indexType type of ES index to write to
     * @param payload   document content to be indexed
     * @return A Try {@link PutRecordBatchResponse} object containing the information
     *     returned by Amazon S3 for the newly created object.
     */
    public Single<PutRecordBatchResponse> index(ESIndexEnumType indexType, List<String> payload) {
        List<Record> records =
                payload.stream().map(
                        jsonDoc -> Record
                                .builder()
                                .data(SdkBytes.fromUtf8String(jsonDoc))
                                .build()).collect(Collectors.toList());

        CompletableFuture<PutRecordBatchResponse> response = firehoseAsyncClient
                .putRecordBatch(builder -> builder
                        .deliveryStreamName(getIndexByType(indexType))
                        .records(records)
                        .build());
        return RxUtils.fromFuture(response);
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
            return elasticsearchRestClient.performRequest(request);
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
            return elasticsearchRestClient.performRequest(request);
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
