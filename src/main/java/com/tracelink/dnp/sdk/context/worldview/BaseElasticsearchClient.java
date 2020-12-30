package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryStringParamKey;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticsearchValidationResult;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.util.Guid;
import com.tracelink.wv.utils.schema.Schema;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.util.json.JsonUtils;
import org.apache.commons.lang3.StringUtils;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.index.query.Operator;
import org.elasticsearch.index.query.QueryStringQueryBuilder;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Class to hold common functionalities between rx and non-rx client
 */
public abstract class BaseElasticsearchClient extends BaseWorldviewClient {

    protected BaseElasticsearchClient(ContextLogger contextLogger,
                                      DnpHeaderData dnpHeaderData,
                                      SchemaValidator schemaValidator,
                                      WvAccessControls wvAccessControls) {
        super(contextLogger, dnpHeaderData, schemaValidator, wvAccessControls);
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
                .id(String.format("%s%s", doc.get(SCHEMA_ID), doc.get("id")))
                .opType(opType);
    }

    protected UpdateRequest toUpdateRequest(String indexName, Map<String, Object> doc) {
        String docId = String.format("%s%s", doc.get(SCHEMA_ID), doc.get("id"));
        return new UpdateRequest(indexName, docId).doc(doc);
    }

    protected ElasticsearchValidationResult validateDoc(String doc, DocWriteRequest.OpType opType) {
        try {
            Try<JsonObject> jsonObject = JsonObject.fromJson(doc);
            Schema schema = getSchema(jsonObject);
            if (opType == DocWriteRequest.OpType.UPDATE && !jsonObject.get().containsKey("id")) {
                throw new NoSuchFieldException("field id not found, required for elasticsearch update operation");
            }
            schemaValidator.validateData(schema, JsonUtils.fromString(doc)).get();
            return new ElasticsearchValidationResult(doc, jsonObject, doesProcessNetworkIdExist(schema));
        } catch (Throwable t) {
            return new ElasticsearchValidationResult(doc, Try.failure(t), false);
        }
    }

    protected Schema getSchema(Try<JsonObject> jsonObject) throws Exception {
        if (jsonObject.isFailure()) {
            throw new Exception("Failed to convert string input to json object", jsonObject.getCause());
        }
        if (!jsonObject.get().containsKey(SCHEMA_ID)) {
            throw new NoSuchFieldException("field " + SCHEMA_ID + " not found");
        }
        if (!jsonObject.get().containsKey(SCHEMA_VERSION)) {
            throw new NoSuchFieldException("field " + SCHEMA_VERSION + " not found");
        }
        return schemaValidator.getSchema(jsonObject.get().getString(SCHEMA_ID),
                jsonObject.get().getInteger(SCHEMA_VERSION));
    }

    private boolean doesProcessNetworkIdExist(Schema schema) throws Exception {
        if (schema.getDataNode().findValue(PROCESS_NETWORK_ID) != null) {
            return true;
        }
        return false;
    }

    protected ElasticsearchValidationResult validateVersion(String doc, Integer currentSchemaVersion) {
        try {
            Try<JsonObject> jsonObject = JsonObject.fromJson(doc);
            Map<String, Object> mapItem = jsonObject.get().getMap();

            int payloadSchemaVersion = Integer.parseInt(mapItem.get(SCHEMA_VERSION).toString());
            String payloadDocId = String.format("%s%s", mapItem.get(SCHEMA_ID), mapItem.get("id"));

            if (payloadSchemaVersion < currentSchemaVersion) {
                throw new BadRequestException("Invalid " + SCHEMA_VERSION + "=" + payloadSchemaVersion
                        + " : cannot update to a lower version of the schema "
                        + "for doc id: " + payloadDocId + " schema version: " + currentSchemaVersion);
            }
            return new ElasticsearchValidationResult(doc, jsonObject);

        } catch (Throwable t) {
            return new ElasticsearchValidationResult(doc, Try.failure(t));
        }
    }


    /**
     * Performs schema validation against the supplied list of json Strings
     * Each string is expected to contain a "schemaId" field.
     * This field will be used to lookup the schema against which to validate.
     *
     * @param documentList The list of documents to validate
     * @param opType elasticsearch operation type
     * @return a list of validationResults.
     */
    public final List<ElasticsearchValidationResult> validateDocs(
            List<String> documentList,
            DocWriteRequest.OpType opType) {
        return documentList.stream()
                .map(input -> validateDoc(input, opType))
                .collect(Collectors.toList());
    }

    protected ElasticsearchValidationResult validateAccessControl(String doc,
                                                                  Map<String, String> accessControlFields) {
        try {
            Try<JsonObject> jsonObject = JsonObject.fromJson(doc);
            Map<String, Object> mapItem = jsonObject.get().getMap();

            String payloadDocId = String.format("%s%s", mapItem.get("schemaId"), mapItem.get("id"));

            if (wvAccessControls.hasAccess(payloadDocId, accessControlFields, dnpHeaderData)) {
                throw new AccessDeniedException("User doesn't have permission to update doc:" + payloadDocId);
            }
            return new ElasticsearchValidationResult(doc, jsonObject);

        } catch (Throwable t) {
            return new ElasticsearchValidationResult(doc, Try.failure(t));
        }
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
    public static String getIndexByType(ESIndexTypeEnum indexType) {
        switch (indexType) {
            case WRITE_ONCE:
                return "write_once";
            case MUTABLE:
            default:
                return "mutable";
        }
    }
}
