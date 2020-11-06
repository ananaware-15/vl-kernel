package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryStringParamKey;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticSearchValidationResult;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.util.Guid;
import com.tracelink.wv.utils.schema.SchemaValidator;
import org.apache.commons.lang3.StringUtils;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.index.query.Operator;
import org.elasticsearch.index.query.QueryStringQueryBuilder;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Class to hold common functionalities between rx and non-rx client
 */
public abstract class BaseElasticSearchClient {

    protected final ContextLogger contextLogger;
    protected final DnpHeaderData dnpHeaderData;
    protected final SchemaValidator schemaValidator;

    protected BaseElasticSearchClient(ContextLogger contextLogger,
                                      DnpHeaderData dnpHeaderData,
                                      SchemaValidator schemaValidator) {
        this.contextLogger = contextLogger;
        this.dnpHeaderData = dnpHeaderData;
        this.schemaValidator = schemaValidator;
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
    protected IndexRequest toIndexRequest(String indexName, Map<String, Object> doc, DocWriteRequest.OpType opType) {
        if (!doc.containsKey("id")
                || (doc.containsKey("id") && StringUtils.isEmpty((String) doc.get("id")))) {
            doc.put("id", Guid.type1());
        }
        return new IndexRequest(indexName)
                .source(doc)
                .id(String.format("%s%s", doc.get("schemaId"), doc.get("id")))
                .opType(opType);
    }

    protected UpdateRequest toUpdateRequest(String indexName, Map<String, Object> doc) {
        String id = String.format("%s%s", doc.get("schemaId"), doc.get("id"));
        return new UpdateRequest(indexName, id).doc(doc);
    }

    protected ElasticSearchValidationResult validateDoc(String doc) {
        try {
            Try<JsonObject> jsonObject = JsonObject.fromJson(doc);
            if (jsonObject.isFailure()) {
                return new ElasticSearchValidationResult(doc, jsonObject);
            }
            if (!jsonObject.get().containsKey("schemaId")) {
                throw new NoSuchFieldException("field schemaId not found");
            }
            schemaValidator.validateData(jsonObject.get().getString("schemaId"), doc).get();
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

    protected QueryStringQueryBuilder constructQueryStringParams(QueryStringQueryBuilder queryStringQueryBuilder,
                                                                 QueryObject queryObject) {

        if (queryObject.getQueryStringParam(QueryStringParamKey.ALLOW_LEADING_WILDCARD) != null) {
            queryStringQueryBuilder.allowLeadingWildcard(
                    queryObject.getQueryStringParam(QueryStringParamKey.ALLOW_LEADING_WILDCARD));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.ANALYZER) != null) {
            queryStringQueryBuilder.analyzer(
                    queryObject.getQueryStringParam(QueryStringParamKey.ANALYZER));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.ANALYZE_WILDCARD) != null) {
            queryStringQueryBuilder.analyzeWildcard(
                    queryObject.getQueryStringParam(QueryStringParamKey.ANALYZE_WILDCARD));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.AUTO_GENERATE_SYNONYMS_PHRASE_QUERY) != null) {
            queryStringQueryBuilder.autoGenerateSynonymsPhraseQuery(
                    queryObject.getQueryStringParam(QueryStringParamKey.AUTO_GENERATE_SYNONYMS_PHRASE_QUERY));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.BOOST) != null) {
            queryStringQueryBuilder.boost(
                    queryObject.getQueryStringParam(QueryStringParamKey.BOOST));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.DEFAULT_FIELD) != null) {
            queryStringQueryBuilder.defaultField(
                    queryObject.getQueryStringParam(QueryStringParamKey.DEFAULT_FIELD));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.DEFAULT_OPERATOR) != null) {
            queryStringQueryBuilder.defaultOperator(
                    Operator.fromString(queryObject.getQueryStringParam(QueryStringParamKey.DEFAULT_OPERATOR)));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.ENABLE_POSITION_INCREMENTS) != null) {
            queryStringQueryBuilder.enablePositionIncrements(
                    queryObject.getQueryStringParam(QueryStringParamKey.ENABLE_POSITION_INCREMENTS));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.FIELDS) != null) {
            queryStringQueryBuilder.fields(
                    queryObject.getQueryStringParam(QueryStringParamKey.FIELDS));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.FUZZINESS) != null) {
            queryStringQueryBuilder.fuzziness(
                    queryObject.getQueryStringParam(QueryStringParamKey.FUZZINESS));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.FUZZY_MAX_EXPANSIONS) != null) {
            queryStringQueryBuilder.fuzzyMaxExpansions(
                    queryObject.getQueryStringParam(QueryStringParamKey.FUZZY_MAX_EXPANSIONS));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.FUZZY_PREFIX_LENGTH) != null) {
            queryStringQueryBuilder.fuzzyPrefixLength(
                    queryObject.getQueryStringParam(QueryStringParamKey.FUZZY_PREFIX_LENGTH));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.FUZZY_TRANSPOSITION) != null) {
            queryStringQueryBuilder.fuzzyTranspositions(
                    queryObject.getQueryStringParam(QueryStringParamKey.FUZZY_TRANSPOSITION));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.LENIENT) != null) {
            queryStringQueryBuilder.lenient(
                    queryObject.getQueryStringParam(QueryStringParamKey.LENIENT));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.MAX_DETERMINIZED_STATES) != null) {
            queryStringQueryBuilder.maxDeterminizedStates(
                    queryObject.getQueryStringParam(QueryStringParamKey.MAX_DETERMINIZED_STATES));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.MINIMUM_SHOULD_MATCH) != null) {
            queryStringQueryBuilder.minimumShouldMatch(
                    queryObject.getQueryStringParam(QueryStringParamKey.MINIMUM_SHOULD_MATCH));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.PHRASE_SLOP) != null) {
            queryStringQueryBuilder.phraseSlop(
                    queryObject.getQueryStringParam(QueryStringParamKey.PHRASE_SLOP));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.QUOTE_ANALYZER) != null) {
            queryStringQueryBuilder.quoteAnalyzer(
                    queryObject.getQueryStringParam(QueryStringParamKey.QUOTE_ANALYZER));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.QUOTE_FIELD_SUFFIX) != null) {
            queryStringQueryBuilder.quoteFieldSuffix(
                    queryObject.getQueryStringParam(QueryStringParamKey.QUOTE_FIELD_SUFFIX));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.REWRITE) != null) {
            queryStringQueryBuilder.rewrite(
                    (String) queryObject.getQueryStringParam(QueryStringParamKey.REWRITE));
        }
        if (queryObject.getQueryStringParam(QueryStringParamKey.TIME_ZONE) != null) {
            queryStringQueryBuilder.maxDeterminizedStates(
                    queryObject.getQueryStringParam(QueryStringParamKey.TIME_ZONE));
        }
        return queryStringQueryBuilder;
    }

    /**
     * Return index name for a given index type
     *
     * @param indexType type of index
     * @return String
     */
    public static String getIndexByType(ESTypeEnum indexType) {
        switch (indexType) {
            case WRITE_ONCE:
                return "write_once";
            case MUTABLE:
            default:
                return "mutable";
        }
    }
}
