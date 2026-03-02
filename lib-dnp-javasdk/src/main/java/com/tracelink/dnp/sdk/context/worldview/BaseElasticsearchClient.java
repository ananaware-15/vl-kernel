package com.tracelink.dnp.sdk.context.worldview;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.google.common.base.Strings;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESApiVersionEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESLogicalOperatorEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryStringParamKey;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticsearchValidationResult;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchCustomizationCache;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvUtils;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchValidationException;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.util.Guid;
import com.tracelink.wv.utils.security.AccessControlHelper;
import com.tracelink.wv.utils.util.json.JsonUtils;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.get.MultiGetRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.client.GetAliasesResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.index.query.Operator;
import org.opensearch.index.query.QueryStringQueryBuilder;
import org.opensearch.search.SearchModule;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.FieldSortBuilder;
import org.opensearch.search.sort.SortBuilder;
import org.opensearch.search.sort.SortOrder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;


/**
 * Class to hold common functionalities between rx and non-rx client
 */
public abstract class BaseElasticsearchClient extends BaseWorldviewClient {

    public static final String DOC_ID_SEPARATOR = "_";
    public static final String DOC_ID = "docId";
    private Map<String, Boolean> responseMap = new ConcurrentHashMap<>();

    protected BaseElasticsearchClient(ContextLogger contextLogger,
                                      DnpHeaderData dnpHeaderData,
                                      ClientSchemaManager clientSchemaManager,
                                      WvAccessControls wvAccessControls,
                                      WorldviewMetricRegistry worldviewMetricRegistry,
                                      RedisClient redisClient,
                                      SolutionClient solutionClient) {
        super(contextLogger, dnpHeaderData, clientSchemaManager, wvAccessControls,
                worldviewMetricRegistry, redisClient, solutionClient);
    }


    protected BaseElasticsearchClient(ContextLogger contextLogger,
                                      DnpHeaderData dnpHeaderData,
                                      ClientSchemaManager clientSchemaManager,
                                      WvAccessControls wvAccessControls,
                                      WorldviewMetricRegistry worldviewMetricRegistry,
                                      RedisClient redisClient,
                                      SolutionClient solutionClient, EventClientRx eventClientRx) {
        super(contextLogger, dnpHeaderData, clientSchemaManager, wvAccessControls,
                worldviewMetricRegistry, redisClient, solutionClient, eventClientRx);
    }

    /**
     * Converts the supplied Map document into an Elasticsearch IndexRequest object.
     * If exists, the combination of the schemaId and the  id in the document will be used as part of
     * the Elasticsearch unique identifier (eg. the _id)
     *
     * @param indexName the name of the index
     * @param doc       the doc to index
     * @return the IndexRequest
     */
    protected IndexRequest toIndexRequest(String indexName, Map<String, Object> doc, DocWriteRequest.OpType opType,
                                          StringBuilder docId) {
        if (!doc.containsKey("id")
                || (doc.containsKey("id") && StringUtils.isEmpty((String) doc.get(ID)))) {
            doc.put(ID, Guid.type1());
        }
        docId.append(generateDocId(doc.get(SCHEMA_ID).toString(), doc.get(ID).toString()));
        doc.put(TIEBREAKER_ID, docId.toString());
        return new IndexRequest(indexName)
                .source(doc)
                .id(docId.toString())
                .opType(opType);
    }

    protected UpdateRequest toUpdateRequest(String indexName, Map<String, Object> doc, StringBuilder docId) {
        docId.append(generateDocId(doc.get(SCHEMA_ID).toString(), doc.get(ID).toString()));
        doc.put(TIEBREAKER_ID, docId.toString());
        return new UpdateRequest(indexName, docId.toString()).doc(doc);
    }

    protected String getProcessNetworkIdToSubstitute(ContextLogger logger) {
        //Use regex if processNetworkId is null or empty.
        if (StringUtils.isEmpty(dnpHeaderData.getProcessNetworkId())) {
            logger.debug("Process network id in DNP Header was empty. "
                    + " Using regex \\* as a substitution in any present custom attributes");
            return "\\*";
        }
        return dnpHeaderData.getProcessNetworkId();
    }

    /**
     * Internal get method to get all documents requested for further access control and content validation
     *
     * @param restHighLevelClient Elasticsearch high level client
     * @param indexType index type
     * @param docIds Elasticsearch document unique identifier
     * @return Elasticsearch document in the format of java map
     * @throws IOException IOException
     */
    protected Map<String, Pair<String, Map<String, Object>>> getInternal(RestHighLevelClient restHighLevelClient,
                                                                         ESIndexTypeEnum indexType,
                                                                         Set<String> docIds) throws IOException {

        var indexNames = getIndexNamesForReadAlias(restHighLevelClient, indexType);

        MultiGetRequest multiGetRequest = new MultiGetRequest();
        docIds.stream()
                .flatMap(docId -> indexNames.stream()
                        .map(indexName -> new MultiGetRequest.Item(indexName, docId)))
                .forEach(multiGetRequest::add);

        if (!multiGetRequest.getItems().isEmpty()) {
            // perform a multiget and return those comes back with matching documents,
            return Arrays.stream(restHighLevelClient.mget(multiGetRequest, RequestOptions.DEFAULT).getResponses())
                    .peek(resp -> {
                        if (resp.isFailed()) {
                            contextLogger.error(resp.getFailure().getMessage(), resp.getFailure().getFailure());
                        }
                    })
                    .filter(resp -> !resp.isFailed())
                    .filter(resp -> resp.getResponse().isExists())
                    .collect(Collectors.toMap(
                            resp -> resp.getResponse().getId(),
                            resp -> Pair.of(resp.getResponse().getIndex(), resp.getResponse().getSourceAsMap()),
                            (doc1, doc2) -> {
                                contextLogger.debug("Duplicate documents found with id: {} and indices: {} and {}",
                                        doc1.getRight().get(TIEBREAKER_ID), doc1.getLeft(), doc2.getLeft());
                                Long timestamp1 = Long.parseLong(doc1.getRight()
                                        .get(LAST_UPDATED_DATE_TIME).toString());
                                Long timestamp2 = Long.parseLong(doc2.getRight()
                                        .get(LAST_UPDATED_DATE_TIME).toString());
                                Pair<String, Map<String, Object>> docToDelete = timestamp1 < timestamp2 ? doc1 : doc2;
                                String deleteDocId =
                                        docToDelete.getRight().get(TIEBREAKER_ID).toString();
                                contextLogger.debug("Deleting document {} from index {}.",
                                        deleteDocId, docToDelete.getLeft());

                                Try.run(() -> restHighLevelClient.delete(
                                                new DeleteRequest(docToDelete.getLeft(),
                                                        deleteDocId),
                                                        RequestOptions.DEFAULT))
                                        .onSuccess(ex ->
                                                contextLogger.debug("Deleted document {} from index {}.",
                                                        deleteDocId,
                                                        docToDelete.getLeft()))
                                        .onFailure(ex ->
                                                contextLogger.warn(String.format("Failed to delete document with "
                                                                + "id %s from index %s",
                                                        deleteDocId,
                                                        docToDelete.getLeft()), ex));
                                return timestamp1 > timestamp2 ? doc1 : doc2;
                            }
                    ));
        } else {
            return Collections.emptyMap();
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
    public final Single<List<ElasticsearchValidationResult>> validateDocs(
            List<String> documentList,
            DocWriteRequest.OpType opType) {
        return Observable.fromIterable(documentList)
                .flatMapSingle(input -> validateDoc(JsonUtils.fromString(input), opType, clientSchemaManager,
                        null))
                .toList();
    }

    /**
     * Performs schema validation against the supplied json string
     * The string is expected to contain a "schemaId" field.
     * This field will be used to lookup the schema against which to validate.
     *
     * @param jsonNode json document in string format
     * @param opType {@link DocWriteRequest.OpType} Elasticsearch write operation type
     * @return {@link ElasticsearchValidationResult}
     */
    protected Single<ElasticsearchValidationResult> validateDoc(JsonNode jsonNode, DocWriteRequest.OpType opType,
                                                                ClientSchemaManager clientSchemaManager,
                                                                ESIndexTypeEnum indexType) {
        return Single.fromCallable(() -> JsonObject.fromJson(Json.IMPL.getMapper()
                                .writerWithDefaultPrettyPrinter()
                        .writeValueAsString(jsonNode)))
                .flatMap(jsonObject -> getSchema(jsonObject, clientSchemaManager, indexType).map(
                        schema -> {
                            try {
                                if (opType == DocWriteRequest.OpType.UPDATE && !jsonObject.get().containsKey("id")) {
                                    throw new NoSuchFieldException(
                                            "field id not found, required for elasticsearch update operation");
                                }
                                var docMap = jsonObject.get().getMap();
                                String subTypeFromPayload = null;
                                if (docMap.get(SUBTYPE) != null) {
                                    subTypeFromPayload = docMap.get(SUBTYPE).toString();
                                }
                                clientSchemaManager.rotCheckAndValidateData(schema, jsonNode, false,
                                        getSolutionId(), subTypeFromPayload, dnpHeaderData.getContextualOwner(),
                                        null, true).get();
                                String docId = null;
                                if (docMap.get("id") != null) {
                                    docId = generateDocId(docMap.get(SCHEMA_ID).toString(),
                                            docMap.get("id").toString());
                                }
                                contextLogger.debug("index: validateDoc: docId: {}", docId);
                                JsonNode propertiesNode = Optional.ofNullable(schema.getDataNode().get(PROPERTIES_NODE))
                                        .orElseGet(NullNode::getInstance);
                                var partnerNetworkNodeId = propertiesNode.get(PARTNER_NETWORK_NODE_ID) != null
                                        ? Optional.ofNullable(((Map<String, Object>) docMap
                                        .get(docMap.get(SCHEMA_ID).toString()))
                                        .get(PARTNER_NETWORK_NODE_ID))
                                        .map(Object::toString).orElse(null) : null;

                                List<String> partnerNetworkNodeIds = Collections.emptyList();

                                if (propertiesNode.get(PARTNER_NETWORK_NODE_IDS) != null) {
                                    Object schemaId = docMap.get(SCHEMA_ID);
                                    if (schemaId != null) {
                                        Map<String, Object> schemaMap =
                                                (Map<String, Object>) docMap.get(schemaId.toString());
                                        if (schemaMap != null) {
                                            partnerNetworkNodeIds = (List<String>) Optional
                                                    .ofNullable(schemaMap.get(PARTNER_NETWORK_NODE_IDS))
                                                    .orElse(Collections.emptyList());
                                        }
                                    }
                                }

                                return new ElasticsearchValidationResult(Json.IMPL.getMapper()
                                                .writerWithDefaultPrettyPrinter()
                                        .writeValueAsString(jsonNode),
                                        jsonObject,
                                        docMap.get(SCHEMA_ID).toString(),
                                        (Integer) docMap.get(SCHEMA_VERSION),
                                        partnerNetworkNodeId,
                                        new HashSet<>(partnerNetworkNodeIds),
                                        propertiesNode.get(PROCESS_NETWORK_ID) != null,
                                        propertiesNode.get(CURRENT_STATE) != null,
                                        docId, subTypeFromPayload);
                            } catch (Throwable t) {
                                return new ElasticsearchValidationResult(Json.IMPL.getMapper()
                                        .writerWithDefaultPrettyPrinter()
                                        .writeValueAsString(jsonNode), Try.failure(t), null,
                                        0, null, Collections.emptySet(),
                                        false, false, null, null);
                            }
                        }))
                .onErrorReturn(t -> new ElasticsearchValidationResult(Json.IMPL.getMapper()
                                .writerWithDefaultPrettyPrinter()
                        .writeValueAsString(jsonNode), Try.failure(t), null,
                        0, null, Collections.emptySet(),
                        false, false, null, null));
    }

    /**
     * Validate the content of the documents, consists of schema version validation and immutable field validation.
     * Any future content validation should go inside this methods
     *
     * @param indexedDocMap indexed/stored document in Java map format
     * @param payloadDocMap input document in Java map format
     * @return {@link ElasticsearchValidationResult}
     */
    protected Single<ElasticsearchValidationResult> validateContent(Map<String, Object> indexedDocMap,
                                                                    Map<String, Object> payloadDocMap,
                                                                    ContextLogger contextLogger,
                                                                    ClientSchemaManager clientSchemaManager,
                                                                    ESIndexTypeEnum indexType) {
        try {
            return getSchema(Try.of(() -> JsonObject.of(payloadDocMap)), clientSchemaManager, indexType)
                    .map(schema -> {
                        String payloadDocId = generateDocId(payloadDocMap.get(SCHEMA_ID).toString(),
                                payloadDocMap.get("id").toString());

                        int payloadSchemaVersion = Integer.parseInt(payloadDocMap.get(SCHEMA_VERSION).toString());
                        int indexedSchemaVersion = Integer.parseInt(indexedDocMap.get(SCHEMA_VERSION).toString());

                        List<String> errorMessages = new ArrayList<>();
                        if (payloadSchemaVersion < indexedSchemaVersion) {
                            errorMessages.add("Invalid " + SCHEMA_VERSION + "=" + payloadSchemaVersion
                                    + " : cannot update to a lower version of the schema "
                                    + "for doc id: " + payloadDocId + " schema version: " + indexedSchemaVersion);
                        }

                        checkImmutableStringField(schema, PARTNER_NETWORK_NODE_ID, indexedDocMap, payloadDocMap)
                                .ifPresent(errorMessages::add);
                        checkImmutabilityPartnerNodeIdsField(schema, indexedDocMap, payloadDocMap, contextLogger)
                                .ifPresent(errorMessages::add);
                        checkImmutableStringField(schema, PROCESS_NETWORK_ID, indexedDocMap,
                                dnpHeaderData.getProcessNetworkId()).ifPresent(errorMessages::add);

                        if (errorMessages.size() > 0) {
                            return new ElasticsearchValidationResult(JsonObject.of(payloadDocMap).toString(),
                                    Try.failure(new BadRequestException(Arrays.toString(errorMessages.toArray()))));
                        }

                        return new ElasticsearchValidationResult(JsonObject.of(payloadDocMap).toString(),
                                Try.of(() -> JsonObject.of(payloadDocMap)));
                    });

        } catch (Throwable t) {
            return Single.just(new ElasticsearchValidationResult(JsonObject.of(payloadDocMap).toString(),
                    Try.failure(t)));
        }
    }

    /**
     * Validate access controls based on the access control fields from a list of indexed documents
     *
     * @param indexedDocs indexed/stored documents
     * @return access control validation results
     */
    protected Map<String, Try<Boolean>> validateAccessControls(Map<String, Map<String, Object>> indexedDocs,
                                                               boolean isUpdate) {
        return indexedDocs.entrySet().stream()
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        doc -> {
                            try {
                                var accessControlFields = getAccessControlFields(doc.getValue());
                                return Try.of(() -> validateAccessControl(doc.getKey(), accessControlFields, isUpdate));
                            } catch (Throwable t) {
                                return Try.failure(t);
                            }
                        }
                ));
    }

    /**
     * Validate access controls based on the access control fields from an indexed document
     * These access control fields are used to check the credentials coming from authz token and {@link DnpHeaderData}
     *
     * @param docId doccument id
     * @param accessControlFields access control fields
     * @throws AccessDeniedException AccessDeniedException
     */
    protected boolean validateAccessControl(String docId, Map<String, Object> accessControlFields, boolean isUpdate)
            throws Exception {
        if (wvAccessControls.hasAccess(docId, accessControlFields, dnpHeaderData, isUpdate, clientSchemaManager)) {
            return true;
        } else {
            throw new AccessDeniedException("User doesn't have permission for doc:" + docId);
        }
    }

    private Map<String, Object> getAccessControlFields(Map<String, Object> indexedDoc) {
        Map<String, Object> accessControlFields =
                new HashMap<>(Map.of(OWNER_ID, indexedDoc.get(OWNER_ID).toString(),
                        SCHEMA_ID, indexedDoc.get(SCHEMA_ID).toString(),
                        SCHEMA_VERSION, indexedDoc.get(SCHEMA_VERSION)));

        var schemaId = indexedDoc.get(SCHEMA_ID).toString();
        var dataMap = (HashMap<String, String>) (indexedDoc.get(schemaId));
        if (dataMap.get(PARTNER_NETWORK_NODE_ID) != null) {
            accessControlFields.put(PARTNER_NETWORK_NODE_ID, dataMap.get(PARTNER_NETWORK_NODE_ID));
        }
        if (dataMap.get(PARTNER_NETWORK_NODE_IDS) != null) {
            try {
                Object fkPartnerNodeIds = Json.IMPL.getMapper()
                        .writeValueAsString(dataMap.get(PARTNER_NETWORK_NODE_IDS));
                accessControlFields.put(PARTNER_NETWORK_NODE_IDS, fkPartnerNodeIds);
            } catch (JsonProcessingException e) {
                throw new RuntimeException("Unable to perform access control check on "
                        + PARTNER_NETWORK_NODE_IDS, e);
            }
        }
        if (dataMap.get(PROCESS_NETWORK_ID) != null) {
            accessControlFields.put(PROCESS_NETWORK_ID, dataMap.get(PROCESS_NETWORK_ID));
        }
        accessControlFields.put(SUBTYPE, indexedDoc.get(SUBTYPE));
        accessControlFields.put(SOLUTION_ID, getSolutionIdWithFallback());

        return accessControlFields;
    }

    private Optional<String> checkImmutableStringField(Schema schema,
                                                       String fieldName,
                                                       Map<String, Object> indexedDocMap,
                                                       Map<String, Object> payloadDocMap) throws Exception {
        if (schema.getDataNode().findValue(fieldName) != null) {
            String payloadFieldValue = ((Map<String, String>) payloadDocMap.get(payloadDocMap.get(SCHEMA_ID)))
                    .get(fieldName);
            return checkImmutableStringField(schema, fieldName, indexedDocMap, payloadFieldValue);
        }
        return Optional.empty();
    }

    private Optional<String> checkImmutableStringField(Schema schema,
                                                       String fieldName,
                                                       Map<String, Object> indexedDocMap,
                                                       String payloadFieldValue) throws Exception {
        if (schema.getDataNode().findValue(fieldName) != null) {
            String indexedFieldValue = ((Map<String, String>) indexedDocMap.get(indexedDocMap.get(SCHEMA_ID)))
                    .get(fieldName);
            if ((indexedFieldValue != null && payloadFieldValue == null)
                    || (!StringUtils.isEmpty(indexedFieldValue)
                    && !indexedFieldValue.equals(payloadFieldValue))) {
                return Optional.of(String.format("%s is immutable field and the value of this field has been set"
                        + " and cannot be updated", fieldName));
            }
        }
        return Optional.empty();
    }

    private Optional<String> checkImmutabilityPartnerNodeIdsField(Schema schema,
                                                                  Map<String, Object> indexedDocMap,
                                                                  Map<String, Object> payloadDocMap,
                                                                  ContextLogger contextLogger) {
        if (schema.getDataNode().findValue(PARTNER_NETWORK_NODE_IDS) != null) {
            JsonArray fkPartnerNodeIdsFromRequestPayload = (JsonArray)((Map<String, Object>) payloadDocMap
                    .get(payloadDocMap.get(SCHEMA_ID))).get(PARTNER_NETWORK_NODE_IDS);
            List<String> fkPartnerNodeIdsFromStoredPayload =
                    ((List<String>) ((Map<String, Object>) indexedDocMap
                            .get(payloadDocMap.get(SCHEMA_ID))).get(PARTNER_NETWORK_NODE_IDS));
            contextLogger.debug("Access Control: fkPartnerNodeIdsFromRequestPayload: {}",
                    fkPartnerNodeIdsFromRequestPayload);
            contextLogger.debug("Access Control: fkPartnerNodeIdsFromStoredPayload: {}",
                    fkPartnerNodeIdsFromStoredPayload);

            if ((fkPartnerNodeIdsFromRequestPayload == null
                    && fkPartnerNodeIdsFromStoredPayload != null)
                    || (fkPartnerNodeIdsFromRequestPayload != null
                    && fkPartnerNodeIdsFromStoredPayload != null
                    && !fkPartnerNodeIdsFromRequestPayload.getList()
                    .containsAll(fkPartnerNodeIdsFromStoredPayload))) {
                return Optional.of("Values in the field "
                        + PARTNER_NETWORK_NODE_IDS
                        + " once set cannot be removed in a subsequent request");
            }
        }
        return Optional.empty();
    }

    private Single<Schema> getSchema(Try<JsonObject> jsonObject, ClientSchemaManager clientSchemaManager,
                                     ESIndexTypeEnum indexType) {
        if (jsonObject.isFailure()) {
            return Single.error(new Exception("Failed to convert string input to json object", jsonObject.getCause()));
        }

        String schemaId;
        int schemaVersion;
        String subType;

        if (!jsonObject.get().containsKey(SCHEMA_ID)) {
            return Single.error(new NoSuchFieldException("field " + SCHEMA_ID + " not found"));
        } else {
            schemaId = jsonObject.get().getString(SCHEMA_ID);
        }

        if (jsonObject.get().containsKey(SUBTYPE)) {
            subType = jsonObject.get().getString(SUBTYPE);
        } else {
            subType = null;
        }

        if (!jsonObject.get().containsKey(SCHEMA_VERSION)) {
            return Single.error(new NoSuchFieldException("field " + SCHEMA_VERSION + " not found"));
        } else {
            schemaVersion = jsonObject.get().getInteger(SCHEMA_VERSION);
        }
        try {
            clientSchemaManager.setRedisClient(redisClient.init().blockingGet());
            clientSchemaManager.setEventClientRx(eventClientRx);
            return loadLatestSchemaFromRedis(schemaId)
                    .toSingle(() -> {
                        String keyToFetch;
                        if (subType != null && indexType.equals(ESIndexTypeEnum.VECTOR)) {
                            keyToFetch = schemaId.split(":")[0] + ":" + subType;
                        } else {
                            keyToFetch = schemaId;
                        }
                        return clientSchemaManager.getSchema(keyToFetch, schemaVersion)
                                .orElseThrow(() -> new Exception("ClientSchemaManager: invalid input: schema is "
                                        + "null. SchemaId:" + keyToFetch + " and Schema Version:" + schemaVersion));
                    });
        } catch (Throwable t) {
            return Single.error(t);
        }

    }

    /**
     * Construct exception and user friendly error messages from failed ElasticsearchValidationResult
     *
     * @param failures Failed {@link ElasticsearchValidationResult}
     * @throws BadRequestException BadRequestException
     */
    protected void handleValidationFailures(List<ElasticsearchValidationResult> failures) throws BadRequestException {
        if (failures.size() > 0) {
            List<String> failureMessages = new ArrayList<>();
            failures.stream().map(failure -> failure.getResult()
                    .getOrElseGet(ex -> {
                        failureMessages.add(String.format("Input: %s -- %s: %s",
                                failure.getInputToValidateSummary(100),
                                ex.getClass().getSimpleName(),
                                ex.getMessage()));
                        return new JsonObject();
                    })).collect(Collectors.toList());

            String errorMessage = String.format("unable to validate 1 or more supplied input: %s",
                    Arrays.toString(failureMessages.toArray()));
            throw new BadRequestException(errorMessage,
                    new ElasticsearchValidationException(errorMessage, failures));
        }
    }

    protected Map<Boolean, List<ElasticsearchValidationResult>> getKeyValidationResult(List<String> keys) {
        return keys.stream()
                .map(key -> {
                    if (key.contains(DOC_ID_SEPARATOR) && key.split(DOC_ID_SEPARATOR).length >= 5) {
                        return new ElasticsearchValidationResult(key,
                                Try.of(() -> JsonObject.of(Map.of("docId", key))));
                    } else {
                        return new ElasticsearchValidationResult(key,
                                Try.failure(new BadRequestException(
                                        "Key needs to be in the format of "
                                                + "<ownerId>_<appName>_<dataspace>_<schemaId>_<id>")));

                    }
                }).collect(Collectors.partitioningBy(vr -> vr.getResult().isSuccess()));
    }

    protected Map<Boolean, List<ElasticsearchValidationResult>> getCreateAccessControlValidationResult(
            List<ElasticsearchValidationResult> validatedInput, Map<String, String> idToIndexMap) {
        return validatedInput.stream()
                .filter(s -> s.getDocId() == null || (s.getDocId() != null && idToIndexMap.get(s.getDocId()) == null))
                .map(s -> {
                    var accessControlFields = new HashMap<String, Object>();
                    if (s.processNetworkIdExists()) {
                        accessControlFields.put(PROCESS_NETWORK_ID, dnpHeaderData.getProcessNetworkId());
                    }
                    if (s.getPartnerNetworkNodeIds() != null
                            && !s.getPartnerNetworkNodeIds().isEmpty()) {
                        try {
                            Object fkPartnerNodeIds = Json.IMPL.getMapper()
                                    .writeValueAsString(s.getPartnerNetworkNodeIds());

                            accessControlFields.put(PARTNER_NETWORK_NODE_IDS, fkPartnerNodeIds);
                        } catch (JsonProcessingException e) {
                            throw new RuntimeException("Unable to perform access control check on "
                                    + PARTNER_NETWORK_NODE_IDS, e);
                        }

                    }
                    if (s.getPartnerNetworkNodeId() != null) {
                        accessControlFields.put(PARTNER_NETWORK_NODE_ID, s.getPartnerNetworkNodeId());
                    }
                    accessControlFields.put(OWNER_ID, dnpHeaderData.getOwnerId());
                    accessControlFields.put(SCHEMA_ID, s.getSchemaId());
                    accessControlFields.put(SCHEMA_VERSION, s.getSchemaVersion());
                    accessControlFields.put(SUBTYPE, s.getSubType());
                    accessControlFields.put(SOLUTION_ID, getSolutionIdWithFallback());

                    return Pair.of(s, Try.of(() ->
                            validateAccessControl(s.getInputToValidateSummary(100),
                                    accessControlFields,
                                    false)));

                }).map(createACResult -> {
                    if (createACResult.getRight().isFailure()) {
                        return new ElasticsearchValidationResult(
                                createACResult.getLeft().getInputToValidateSummary(100),
                                Try.failure(createACResult.getRight().getCause()));
                    } else {
                        return createACResult.getLeft();
                    }
                }).collect(Collectors.partitioningBy(vr -> vr.getResult().isSuccess()));
    }

    /**
     * Validate access control for delete and get operation where the input is the document ids.
     * In this case we set the original docs as null and the doc ids are taken from indexed/stored docs
     *
     * @param indexedDocs indexed/stored docs
     * @return Map of List {@link ElasticsearchValidationResult} keyed by boolean values
     */
    protected Map<Boolean, List<ElasticsearchValidationResult>> getUpdateAccessControlValidationResult(
            Map<String, Map<String, Object>> indexedDocs) {
        return getUpdateAccessControlValidationResult(indexedDocs, null);
    }

    protected Map<Boolean, List<ElasticsearchValidationResult>> getUpdateAccessControlValidationResult(
            Map<String, Map<String, Object>> indexedDocs,
            Map<String, Map<String, Object>> originalDocs) {

        boolean isUpdate = originalDocs != null;
        return validateAccessControls(indexedDocs, isUpdate)
                .entrySet().stream()
                .map(entry -> {
                    if (entry.getValue().isFailure()) {
                        return new ElasticsearchValidationResult(entry.getKey(),
                                Try.failure(entry.getValue().getCause()));
                    } else {
                        if (MapUtils.isEmpty(originalDocs)) {
                            return new ElasticsearchValidationResult(entry.getKey(),
                                    Try.of(() -> JsonObject.of(Map.of("docId", entry.getKey()))));
                        } else {
                            return new ElasticsearchValidationResult(entry.getKey(),
                                    Try.of(() -> JsonObject.of(originalDocs.get(entry.getKey()))));
                        }
                    }
                }).collect(Collectors.partitioningBy(vr -> vr.getResult().isSuccess()));
    }

    protected Single<Map<Boolean, List<ElasticsearchValidationResult>>> getContentValidationResult(
            Map<String, Map<String, Object>> indexedDocs,
            Map<String, Map<String, Object>> payloadDocs,
            ContextLogger contextLogger,
            ClientSchemaManager clientSchemaManager,
            ESIndexTypeEnum indexType) {


        return Observable.fromIterable(payloadDocs.entrySet())
                .filter(doc -> indexedDocs.get(doc.getKey()) != null)
                .flatMapSingle(doc -> validateContent(indexedDocs.get(doc.getKey()),
                        doc.getValue(), contextLogger, clientSchemaManager, indexType))
                .toList()
                .map(x -> x.stream().collect(Collectors.partitioningBy(vr -> vr.getResult().isSuccess())));

    }

    /**
     * Inject access control query into Elasticsearch query string query. It filters the query by the ownerId from
     * the dnp context/header, followed by partnerId from authz token if linking is enabled.
     * Lastly, if processNetworkId is present in the schema, then the processNetworkId from the dnp context/header
     * will have to match the documents as well.
     *
     * @param schemaId document schemaId
     * @return access control string
     * @throws Exception Exception
     */
    protected String injectAccessControl(String schemaId, ClientSchemaManager clientSchemaManager) throws Exception {

        boolean isLinkingEnabled = AccessControlHelper.isLinkingEnabled(schemaId,
                wvAccessControls.isLinkingOn(),
                wvAccessControls.getLinkingOffObjectTypes());

        var propertiesNode =
                Optional.ofNullable(clientSchemaManager.getSchema(schemaId).getDataNode().get(PROPERTIES_NODE));

        if (propertiesNode.map(node -> node.get(PROCESS_NETWORK_ID))
                .map(node -> isLinkingEnabled)
                .orElse(false)) {
            return injectProcessNetworkMembership(schemaId, propertiesNode);
        } else if (propertiesNode.map(node ->
                        Optional.ofNullable(node.get(PARTNER_NETWORK_NODE_ID))
                                .orElse(node.get(PARTNER_NETWORK_NODE_IDS)))
                .map(node -> isLinkingEnabled)
                .orElse(false)) {
            return injectApplicationMembership(schemaId, propertiesNode);
        } else {
            return injectSubTypeAccessControl(schemaId) + injectOwnerAccessControl();
        }
    }

    private String injectProcessNetworkMembership(String schemaId,
                                                  Optional<JsonNode> propertiesNode)
            throws AccessDeniedException {

        StringBuilder queryStringSB = new StringBuilder();

        if (StringUtils.isEmpty(dnpHeaderData.getProcessNetworkId())) {
            throw new AccessDeniedException(
                    String.format("Invalid request - processNetworkId "
                                    + "is missing to query the object type %s",
                            schemaId));
        }

        var processNetworkMembershipNetworkNodeIds = wvAccessControls
                .getTokenClient().getProcessNetworkMembershipNetworkNodeIds(processNetworkId);

        if (CollectionUtils.isEmpty(processNetworkMembershipNetworkNodeIds)) {
            throw new AccessDeniedException(String.format("Invalid request - membership "
                    + "is missing to query the object type %s", schemaId));
        }

        if (AccessControlHelper.isOwner(ownerId, processNetworkMembershipNetworkNodeIds)) {
            Set<String> processTeamMemberships =
                    WvUtils.getProcessTeamMembershipsForPN(processNetworkId, wvAccessControls.getTokenClient());
            queryStringSB.append(injectPartnerNetworkNodeIdFromHeaders(schemaId, propertiesNode))
                    .append(injectProcessNetworkAccessControl(schemaId))
                    .append(injectSubTypeAccessControl(schemaId))
                    .append(injectOwnerAccessControl())
                    .append(injectProcessTeamAccessControl(schemaId, processTeamMemberships));
        } else {
            queryStringSB.append(injectPartnerNetworkNodeIdFromHeaders(schemaId, propertiesNode))
                    .append(injectProcessNetworkAccessControl(schemaId))
                    .append(injectSubTypeAccessControl(schemaId))
                    .append(injectOwnerAccessControl())
                    .append(injectPartnerAccessControl(schemaId, processNetworkMembershipNetworkNodeIds));
        }

        return queryStringSB.toString();

    }

    private String injectApplicationMembership(String schemaId,
                                               Optional<JsonNode> propertiesNode)
            throws AccessDeniedException {
        StringBuilder queryStringSB = new StringBuilder();

        var appMembershipNetworkNodeIds = wvAccessControls.getTokenClient()
                .getMembershipNetworkNodeId(ownerId, application);

        if (CollectionUtils.isEmpty(appMembershipNetworkNodeIds)) {
            throw new AccessDeniedException(String.format("Invalid request - membership "
                    + "is missing to query the object type %s", schemaId));
        }

        queryStringSB.append(injectPartnerNetworkNodeIdFromHeaders(schemaId, propertiesNode))
                .append(injectSubTypeAccessControl(schemaId));
        if (AccessControlHelper.isOwner(ownerId, appMembershipNetworkNodeIds)) {
            queryStringSB.append(injectOwnerAccessControl());
        } else {
            queryStringSB.append(injectOwnerAccessControl())
                    .append(injectPartnerAccessControl(schemaId, appMembershipNetworkNodeIds));

        }
        return queryStringSB.toString();
    }

    private String injectProcessNetworkAccessControl(String schemaId) {
        return " AND " + schemaId.replace(":", "\\:") + "." + PROCESS_NETWORK_ID + ":\""
                + dnpHeaderData.getProcessNetworkId() + "\"";
    }

    private String injectOwnerAccessControl() {
        return " AND " + OWNER_ID + ":\"" + ownerId + "\"";
    }

    /**
     * Injects subtype access control into the query string based on the business object from DNP header data.
     * This method adds a filter condition to restrict query results to documents matching the specified subtype.
     * If the business object is empty or null, no additional filtering is applied.
     *
     * @return a query string fragment that filters by subtype, or an empty string if no subtype filtering is needed.
     *         The returned string is in the format " AND subtype:\"businessObjectValue\"" when filtering is applied.
     */
    private String injectSubTypeAccessControl(String schemaId) {
        if (StringUtils.isEmpty(dnpHeaderData.getBusinessObject())
                || dnpHeaderData.getBusinessObject().equals(dnpHeaderData.getBaseObjectType())
                || !AccessControlHelper.isBaseObjectTypeEqualToSchemaId(dnpHeaderData.getBaseObjectType(), schemaId)) {
            return "";
        }
        return " AND " + SUBTYPE + ":\"" + getSubTypeFromBusinessObject(dnpHeaderData.getBusinessObject()) + "\"";
    }

    /**
     * Injects partner network node ID access control query fragment based on DNP header data.
     * This method constructs an Elasticsearch query string that filters documents by partner network node ID
     * from the request headers. It handles both single partner network node ID and multiple partner network
     * node IDs fields in the schema properties.
     *
     * @param schemaId the schema identifier used to construct the field path in the query, will be escaped
     *                 to handle special characters like colons
     * @param propertiesNode an Optional containing the JSON node with schema properties that may include
     *                      PARTNER_NETWORK_NODE_ID and/or PARTNER_NETWORK_NODE_IDS fields
     * @return a query string fragment for partner network node ID filtering
     */
    private String injectPartnerNetworkNodeIdFromHeaders(String schemaId, Optional<JsonNode> propertiesNode) {
        String partnerNetworkNodeId = dnpHeaderData.getPartnerNetworkNodeId();
        if (StringUtils.isEmpty(partnerNetworkNodeId) || propertiesNode.isEmpty()) {
            return "";
        }

        JsonNode properties = propertiesNode.get();
        StringBuilder query = new StringBuilder();
        String escapedSchemaId = schemaId.replace(":", "\\:");
        if (properties.get(PARTNER_NETWORK_NODE_ID) != null && properties.get(PARTNER_NETWORK_NODE_IDS) != null) {
            query.append(" AND ").append(" ( "
                    + escapedSchemaId + "."
                    + PARTNER_NETWORK_NODE_ID + ":\"" + partnerNetworkNodeId + "\""
                    + " OR "
                    + escapedSchemaId + "."
                    + PARTNER_NETWORK_NODE_IDS + ":\"" + partnerNetworkNodeId + "\""
                    + " ) ");
        } else if (properties.get(PARTNER_NETWORK_NODE_ID) != null) {
            query.append(" AND ").append(escapedSchemaId)
                    .append(".")
                    .append(PARTNER_NETWORK_NODE_ID)
                    .append(":\"").append(partnerNetworkNodeId).append("\"");
        } else if (properties.get(PARTNER_NETWORK_NODE_IDS) != null) {
            query.append(" AND ").append(escapedSchemaId)
                    .append(".").append(PARTNER_NETWORK_NODE_IDS)
                    .append(":\"").append(partnerNetworkNodeId)
                    .append("\"");
        }
        return query.length() > 0 ? query.toString() : "";
    }

    private String getSubTypeFromBusinessObject(String businessObject) {
        if (!Strings.isNullOrEmpty(businessObject) && businessObject.contains(":")) {
            businessObject = StringUtils.split(businessObject, ":")[1];
            contextLogger.debug("BaseElasticsearchClient: businessObject contains ':' {}", businessObject);
        }
        return businessObject;
    }


    private String injectPartnerAccessControl(String schemaId,
                                              Set<String> partnerNetworkNodeId) {
        StringBuilder partnerNodeIdsConcatenated = new StringBuilder(":(\"");
        Iterator<String> itr = partnerNetworkNodeId.iterator();
        if (itr.hasNext()) {
            partnerNodeIdsConcatenated.append(itr.next());
        }
        while (itr.hasNext()) {
            partnerNodeIdsConcatenated.append("\" \"").append(itr.next());
        }
        partnerNodeIdsConcatenated.append("\")");

        StringBuilder combinedQuery = new StringBuilder(" AND ");
        combinedQuery.append(" ( "
                + schemaId.replace(":", "\\:") + "."
                + PARTNER_NETWORK_NODE_ID + partnerNodeIdsConcatenated
                + " OR "
                + schemaId.replace(":", "\\:") + "."
                + PARTNER_NETWORK_NODE_IDS + partnerNodeIdsConcatenated
                + " ) ");

        return combinedQuery.toString();
    }

    private String injectProcessTeamAccessControl(String schemaId,
                                                  Set<String> processTeamMembershipIds) {
        if (processTeamMembershipIds == null || processTeamMembershipIds.isEmpty()) {
            return "";
        }
        StringBuilder partnerNodeIdsConcatenated = new StringBuilder(":(\"");
        Iterator<String> itr = processTeamMembershipIds.iterator();
        if (itr.hasNext()) {
            partnerNodeIdsConcatenated.append(itr.next());
        }
        while (itr.hasNext()) {
            partnerNodeIdsConcatenated.append("\" \"").append(itr.next());
        }
        partnerNodeIdsConcatenated.append("\")");

        StringBuilder combinedQuery = new StringBuilder(" AND ");
        combinedQuery.append(" ( "
                + schemaId.replace(":", "\\:") + "."
                + PARTNER_NETWORK_NODE_ID + partnerNodeIdsConcatenated
                + " OR "
                + schemaId.replace(":", "\\:") + "."
                + PARTNER_NETWORK_NODE_IDS + partnerNodeIdsConcatenated
                + " ) ");

        return combinedQuery.toString();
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
     * Return index alias for a given index and action type
     *
     * @param indexType type of index
     * @param elasticsearchActionType elasticsearchActionType
     * @return String
     */
    public static String getIndexAliasByTypeAndAction(ESIndexTypeEnum indexType,
                                                      ElasticsearchActionType elasticsearchActionType) {
        return getIndexByType(indexType) + elasticsearchActionType.getIndexAliasSuffix();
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
            case VECTOR:
                return "vector";
            case MUTABLE:
            default:
                return "mutable";
        }
    }

    protected String generateDocId(String schemaId, String id) {
        return String.join(DOC_ID_SEPARATOR, ownerId, application, dataspace, schemaId, id);
    }

    protected Map<String, String> validateKeysAndAccessControl(RestHighLevelClient restHighLevelClient,
                                                               ESIndexTypeEnum indexType,
                                                               List<String> keys)
            throws BadRequestException, IOException {

        var keyValidationResult = getKeyValidationResult(keys);
        var keyValidationFailures = keyValidationResult.getOrDefault(Boolean.FALSE, Collections.emptyList());
        var keyValidationSuccesses = keyValidationResult.getOrDefault(Boolean.TRUE, Collections.emptyList());

        var docIds = keyValidationSuccesses.stream()
                .map(s -> s.getResult().get().getMap())
                .filter(mapItem -> mapItem.get("docId") != null)
                .map(mapItem -> mapItem.get("docId").toString())
                .collect(Collectors.toList());

        var indexedDocs = getInternal(restHighLevelClient, indexType, new HashSet<>(docIds));
        var idToContentMap = indexedDocs.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, item -> item.getValue().getRight()));
        var idToIndexMap = indexedDocs.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, item -> item.getValue().getLeft()));
        var accessControlCheckResult = getUpdateAccessControlValidationResult(idToContentMap);
        var accessControlFailures = accessControlCheckResult.getOrDefault(Boolean.FALSE, Collections.emptyList());
        List<ElasticsearchValidationResult> failures =
                Stream.concat(keyValidationFailures.stream(), accessControlFailures.stream())
                        .collect(Collectors.toList());
        handleValidationFailures(failures);
        return idToIndexMap;
    }

    protected void parseSortAggregationQuery(SearchSourceBuilder searchSourceBuilder,
                                             String query,
                                             String subTypeNameToSubstitute,
                                             boolean isSortQuery,
                                             Boolean isProviderNameSet) throws IOException, BadRequestException {
        SearchModule searchModule = new SearchModule(Settings.EMPTY, Collections.emptyList());

        if (isSortQuery) {
            /***
             * Regex Explanation:
             * For Sorting(nested path):
             *            Allow matches for regex ending with colon so that if a ext_CustomTypeDef is mentioned in
             *            nested path variable in this sorting query - that is not substituted.
             * For keyword/normalized:
             *            Allow for an optional keyword/normalized to follow custom attribute name.
             *            Example: It should match baseType.ext_cust.keyword and baseType.ext_cust.normalized
             *            But not .ext_cust.someAttr in baseType.ext_cust.someAttr
             *
             * In Addition to above, when isProviderNameSet=true:
             *            We allow the regex to match a Dot (.) so that we can guard the standard attribute
             *            within a custom typedef use-case.
             */
            String custAttrRegex;
            if (isProviderNameSet) {
                //Gen2 subtype
                custAttrRegex = "\\.{1}(ext_){1}[\\w\\d\\.]+"
                        + "([.]{1}(keyword|normalized){1})*[\\s]*[\"]{1}[\\s]*[:]{1}";
            } else {
                //Gen1 subtype
                custAttrRegex = "\\.{1}(ext_){1}[\\w\\d]+([.]{1}(keyword|normalized){1})*[\\s]*[\"]{1}[\\s]*[:]{1}";
            }


            //Sorting and Aggregation Queries do not support regex in fieldNames.
            String updatedQueryAfterSubstitution = ElasticsearchUtils
                    .performCommonCustomAttributeSubstitution(contextLogger,
                            custAttrRegex,
                            dnpHeaderData.getProcessNetworkId(),
                            subTypeNameToSubstitute,
                            query,
                            false,
                            isProviderNameSet);

            XContentParser parser = XContentType.JSON
                    .xContent()
                    .createParser(new NamedXContentRegistry(searchModule.getNamedXContents()),
                            null,
                            updatedQueryAfterSubstitution);

            // To maintain API consistency with aggregation query, we require user to pass the sort field name
            // Prior to passing it to the builder, we have to skip the first three tokens
            parser.nextToken();
            parser.nextToken();
            parser.nextToken();
            var sortBuilders = SortBuilder.fromXContent(parser);
            sortBuilders.forEach(searchSourceBuilder::sort);
            searchSourceBuilder.sort(new FieldSortBuilder(TIEBREAKER_ID).order(SortOrder.ASC));
        } else {
            /***
             * Regex Explanation:
             * For Aggregation(field):
             *            Allow matches for attr ending with "(Double Quote).
             * For keyword/normalized:
             *            Allow for an optional keyword/normalized to follow custom attribute name.
             *            Example: It should match baseType.ext_cust.keyword and baseType.ext_cust.normalized
             *            But not .ext_cust.someAttr in baseType.ext_cust.someAttr
             *
             * In Addition to above, when isProviderNameSet=true:
             *            We allow the regex to match a Dot (.) so that we can guard the standard attribute
             *            within a custom typedef use-case.
             */
            String custAttrRegex;
            if (isProviderNameSet) {
                //Gen 2 subtype
                custAttrRegex = "\\.{1}(ext_){1}[\\w\\d\\.]+([.]{1}(keyword|normalized){1})*[\\s]*[:\"]{1}";
            } else {
                //Traditional subtype
                custAttrRegex = "\\.{1}(ext_){1}[\\w\\d]+([.]{1}(keyword|normalized){1})*[\\s]*[:\"]{1}";
            }

            //Sorting and Aggregation Queries do not support regex in fieldNames.
            String updatedQueryAfterSubstitution = ElasticsearchUtils
                    .performCommonCustomAttributeSubstitution(contextLogger,
                            custAttrRegex,
                            dnpHeaderData.getProcessNetworkId(),
                            subTypeNameToSubstitute,
                            query,
                            false,
                            isProviderNameSet);

            XContentParser parser = XContentType.JSON
                    .xContent()
                    .createParser(new NamedXContentRegistry(searchModule.getNamedXContents()),
                            null,
                            updatedQueryAfterSubstitution);

            searchSourceBuilder.parseXContent(parser);
        }
    }

    protected Set<String> getIndexNamesForReadAlias(RestHighLevelClient restHighLevelClient, ESIndexTypeEnum indexType)
            throws IOException {
        String indexAliasName = getIndexAliasByTypeAndAction(indexType, ElasticsearchActionType.READ);
        GetAliasesRequest getAliasesRequest = new GetAliasesRequest(indexAliasName);
        GetAliasesResponse getAliasesResponse = restHighLevelClient.indices()
                .getAlias(getAliasesRequest, RequestOptions.DEFAULT);
        return getAliasesResponse.getAliases().keySet();
    }

    /**
     * load latest schema from redis to schema validator
     * Call No-ops for now, since MDM is not ready for this change.
     * Details can be found here: https://tracelink.jira.com/browse/TLNK-50522
     *
     * @param schemaId schemaId
     * @return schema
     */
    protected Completable loadLatestSchemaFromRedis(String schemaId) throws Exception {
        return getNoOpsLatestCustomizationFromRedis(getSolutionId(), schemaId)
                .doOnSuccess(customization -> {
                    contextLogger.debug("BaseElasticsearchClient: calling NoOps on customization");
                })
                .doOnError(e -> {
                    contextLogger.error("BaseElasticsearchClient: failed to call NoOps on customization", e);
                }).ignoreElement();
    }

    /**
     * Gets schemaIds query concat with each other using logical OR operator
     *
     * @param schemaIds schemaIds to be queried
     * @return combined schemaIds query
     */
    protected Single<String> createSchemaQuery(String[] schemaIds, ClientSchemaManager clientSchemaManager) {
        Single<List<String>> singleOfSchemaIdsQuery = constructSchemaIdsAndAclQuery(schemaIds, clientSchemaManager);
        return singleOfSchemaIdsQuery
                .map(schemaIdsQueryList ->
                        schemaIdsQueryList
                                .stream()
                                .skip(1)
                                .reduce(schemaIdsQueryList.get(0), (schemaIdsQueryTillNow, schemaIdQuery) ->
                                        schemaIdsQueryTillNow + " " + ESLogicalOperatorEnum.OR + " " + schemaIdQuery)
                );
    }

    /**
     * Gets a list of schemaId query
     *
     * @param schemaIds schemaIds to be queried
     * @return list of schemaId query
     */
    private Single<List<String>> constructSchemaIdsAndAclQuery(String[] schemaIds,
                                                               ClientSchemaManager clientSchemaManager) {
        return Completable.fromCallable(() -> {
            if (schemaIds == null || schemaIds.length == 0) {
                throw new BadRequestException(SCHEMA_IDS + " cannot be empty");
            }
            return Completable.complete();
        }).andThen(Observable
                .fromArray(schemaIds)
                .map((schemaId) -> {
                    if (schemaId == null || schemaId.trim().length() == 0) {
                        throw new BadRequestException(SCHEMA_IDS + " cannot have a empty schemaId");
                    }
                    if (clientSchemaManager.getSchema(schemaId) == null) {
                        throw new BadRequestException("Schema for " + schemaId + " is not found");
                    }
                    return new StringBuilder()
                            .append("(")
                            .append(SCHEMA_ID)
                            .append(":\"")
                            .append(schemaId)
                            .append("\"")
                            .append(!PropertiesUtils.isLocal()
                                    ? injectAccessControl(schemaId, clientSchemaManager) : "")
                            .append(")")
                            .toString();
                })
                .toList());
    }

    /**
     * Returns true if the immediate parent field type is nested
     * @param absoluteFieldPath absoluteFieldPath
     * @return boolean
     */
    protected Boolean isImmediateParentFieldNested(String absoluteFieldPath) {
        String[] field = absoluteFieldPath.split("[.]");
        String fieldToSearch = absoluteFieldPath.replace("."
                + field[field.length - 1], "");

        if (responseMap.containsKey(fieldToSearch)) {
            contextLogger.debug("Response returned directly from the request level map.");
            return responseMap.get(fieldToSearch);
        } else {
            contextLogger.debug("Response returned after processing the es mapping.");
            Map<String, Object> esMapping = getEsMappingForSchemaId(field[0]);
            for (String key : esMapping.keySet()) {
                requestLevelMap(esMapping, key, field[0]);
            }
            return responseMap.getOrDefault(fieldToSearch, false);
        }
    }

    /**
     * Returns as map with field type and corresponding boolean result if it contains nested field or not
     * @param esMapping esMapping
     * @param key key
     * @param parent parent
     * @return map containing field type and corresponding boolean result
     */
    protected void requestLevelMap(Map<String, Object> esMapping,
                                                   String key,
                                                   String parent) {
        parent = parent + "." + key;
        Map<String, Object> map = (Map<String, Object>) esMapping.get(key);
        if (map.containsKey("type") && map.containsKey("properties")) {
            responseMap.put(parent, map.get("type").equals("nested"));
            esMapping = (Map<String, Object>) map.get("properties");
            List<String> keysToSearch1 = new ArrayList<>(esMapping.keySet());
            for (String key1 : keysToSearch1) {
                requestLevelMap(esMapping, key1, parent);
            }
        } else if (map.containsKey("type")) {
            responseMap.put(parent, map.get("type").equals("nested"));
            map.remove(key);
        } else {
            if (map.containsKey("properties")) {
                responseMap.put(parent, false);
                esMapping = (Map<String, Object>) map.get("properties");
                for (String key1 : esMapping.keySet()) {
                    requestLevelMap(esMapping, key1, parent);
                }
            }
        }
    }


    /**
     * Gets a schema mapping from schema repo
     * @param schemaId schemaId
     * @return map
     */
    protected Map<String, Object> getEsMappingForSchemaId(String schemaId) {
        String appName = schemaId.split(":")[0];

        List<String> esMappings = SchemasRepo.getInstance(null, contextLogger).getESMappingsForApp(appName);

        return esMappings
                .stream()
                .map(JsonObject::fromJson)
                .filter(Try::isSuccess)
                .map(Try::get)
                .filter((esMapping) -> {
                    if (esMapping != null) {
                        return esMapping.getJsonObject("properties").containsKey(schemaId);
                    } else {
                        return false;
                    }
                })
                .map(mapping -> mapping.getJsonObject("properties").getJsonObject(schemaId)
                .getJsonObject("properties").getMap())
                .limit(1).findFirst().orElse(new HashMap<>());
    }

    /**
     * Validates a JSON payload against an Elasticsearch (ES) mapping for subtype/base mapping.
     *
     * @param payload the JSON payload to be validated.
     * @return a Single that emits the validated JSON payload as a string.
     * @throws BadRequestException if the payload could not be translated to JSON.
     */
    protected Single<String> validatePayloadAgainstESMapping(String payload,
                                                             ESIndexTypeEnum indexType,
                                                             ESApiVersionEnum apiVersion,
                                                             RestHighLevelClient restHighLevelClient,
                                                             DnpContextRx dnpContextRx,
                                                             ElasticsearchCustomizationCache
                                                                     .ElasticsearchCustomizationCacheBundledEntry
                                                                     elasticsearchCustomizationCacheBundledEntry) {
        contextLogger.debug("WV ES API version: {}", apiVersion.toString());
        return Single.fromCallable(() -> {
            Set<String> storedFields;
            if (apiVersion == ESApiVersionEnum.V2) {
                storedFields = elasticsearchCustomizationCacheBundledEntry
                        .getCacheEntry()
                        .getMappingFieldsSet()
                        .stream()
                        .filter(storeAndNonStoreFields ->
                                storeAndNonStoreFields.getRight() == true)
                        .map(storedFieldsTrue -> storedFieldsTrue.getLeft())
                        .collect(Collectors.toSet());
            } else {
                storedFields = elasticsearchCustomizationCacheBundledEntry.getCacheEntry()
                        .getMappingFieldsSet().stream()
                        .map(mappingFields -> mappingFields.getLeft())
                        .collect(Collectors.toSet());
            }

            if (storedFields == null || storedFields.isEmpty()) {
                throw new SchemaValidationException("The ES Mapping for the object "
                        + "you are attempting to index is incorrectly set or none of store attributes "
                        + "are set to true. No data in the payload will be stored.");
            }

            contextLogger.debug("Initial storedFields count={}, storedFields={}", storedFields.size(), storedFields);
            Set<String> finalStoredFieldSet = addOriginalVectorEmbeddingFields(storedFields, contextLogger);
            contextLogger.debug("Final storedFields count={}, finalStoredFieldSet={}",
                    finalStoredFieldSet.size(), finalStoredFieldSet);

            JsonObject payloadJson = JsonObject.fromJson(payload).get();
            String schemaId = payloadJson.getString(SCHEMA_ID);
            contextLogger.debug(() -> "Original payloadJson (before strip Off)=" + payloadJson);
            JsonObject finalPayloadJson =  stripOffAttributesFromPayload(payloadJson,
                    finalStoredFieldSet, null,
                    schemaId,
                    payloadJson.getString(SUBTYPE),
                    elasticsearchCustomizationCacheBundledEntry.isProviderNameSetForSubtype(), contextLogger);
            contextLogger.debug(() -> "Final payloadJson (after strip off)=" + finalPayloadJson);

            // If it does not contain schema node then add it.
            if (!finalPayloadJson.containsKey(schemaId)) {
                finalPayloadJson.put(schemaId, new JsonObject());
                contextLogger.debug("finalPayloadJson does not contain schema section. "
                        + "It's added by WV layer.");
            }

            return finalPayloadJson;
        }).map(JsonObject::toString);
    }

    /**
     * Adds original field absolute paths for fields ending with "_vector"
     * when they are nested under "_vectors" or "_vectors_array" segments.
     *
     * @param storedFields  the set of stored field paths from ES mapping
     * @param contextLogger logger used for debug tracing
     * @return a new Set containing original vector embedding fields along with original set of storedFields.
     */
    private Set<String> addOriginalVectorEmbeddingFields(
            Set<String> storedFields,
            ContextLogger contextLogger) {

        if (storedFields == null || storedFields.isEmpty()) {
            return storedFields;
        }

        Set<String> enhanced = new HashSet<>(storedFields.size() * 2);
        enhanced.addAll(storedFields);

        for (String fieldPath : storedFields) {

            if (fieldPath == null || !fieldPath.endsWith(VECTOR_SUFFIX)) {
                continue;
            }

            int lastDotIndex = fieldPath.lastIndexOf('.');
            String lastPart = lastDotIndex >= 0
                    ? fieldPath.substring(lastDotIndex + 1)
                    : fieldPath;

            String originalField =
                    lastPart.substring(0, lastPart.length() - VECTOR_SUFFIX.length());

            contextLogger.debug("Vector field detected: {}, original field: {}", fieldPath, originalField);

            String[] parts = fieldPath.split("\\.");
            StringBuilder parentBuilder = new StringBuilder();

            for (int i = 0; i < parts.length; i++) {

                String segment = parts[i];
                if (segment.endsWith(VECTORS_SUFFIX) || segment.endsWith(VECTORS_ARRAY_SUFFIX)) {
                    if (parentBuilder.length() > 0) {
                        String finalField = parentBuilder + "." + originalField;
                        contextLogger.debug("Adding original field: {} (from vector field: {})",
                                finalField, fieldPath
                        );
                        enhanced.add(finalField);
                    }
                    break;
                }

                if (parentBuilder.length() > 0) {
                    parentBuilder.append('.');
                }
                parentBuilder.append(segment);
            }
        }

        return enhanced;
    }


    /**
     * For V2: To strip off the fields from the payload whose store property in ES Mapping set as false.
     * For V1: To strip off the fields from the payload which are not correctly set in ES Mapping.
     * @param jsonObject   The JSON object to be validated
     * @param storedFields The set of stored fields
     * @param parentField  The name of the parent field, if any.
     * @return The validated JSON object with false attributes removed.
     */
    protected static JsonObject stripOffAttributesFromPayload(JsonObject jsonObject,
                                                              Set<String> storedFields,
                                                              String parentField,
                                                              String basetypeName,
                                                              String subtypeName,
                                                              Boolean isProviderNameSetForSubtype,
                                                              ContextLogger contextLogger) {
        Iterator<String> fieldIterator = jsonObject.fieldNames().iterator();
        Map<String, Object> customAttrToAddToPayloadWithESMappingPrefix = new HashMap<>();
        Set<String> fieldsToStripOffFromPayload = new HashSet<>();

        while (fieldIterator.hasNext()) {
            String field = fieldIterator.next();
            String absoluteField = StringUtils.isEmpty(parentField) ? field : parentField + "." + field;
            // This field is valid, recursively validate any nested objects
            if (jsonObject.getValue(field) instanceof JsonObject) {
                stripOffAttributesFromPayload(jsonObject.getJsonObject(field), storedFields,
                        absoluteField,
                        basetypeName,
                        subtypeName,
                        isProviderNameSetForSubtype,
                        contextLogger);
                if (jsonObject.getJsonObject(field) != null
                        && jsonObject.getJsonObject(field).isEmpty()) {
                    fieldsToStripOffFromPayload.add(field);
                }
            } else if (jsonObject.getValue(field) instanceof JsonArray) {
                // If the field is an array, validate each item in the array
                JsonArray jsonArray = jsonObject.getJsonArray(field);
                Boolean doesJsonArrayNotContainJsonObject = false;
                Integer numberOfEmptyJsonArrayElements = 0;
                for (int i = 0; i < jsonArray.size(); i++) {
                    if (jsonArray.getValue(i) instanceof JsonObject) {
                        stripOffAttributesFromPayload(jsonArray.getJsonObject(i), storedFields,
                                absoluteField,
                                basetypeName,
                                subtypeName,
                                isProviderNameSetForSubtype,
                                contextLogger);
                        if (jsonArray.getJsonObject(i) != null
                                && jsonArray.getJsonObject(i).isEmpty()) {
                            //if all elements of jsonArray are empty, only then we remove the jsonArray parent field.
                            numberOfEmptyJsonArrayElements++;
                        }
                    } else {
                        doesJsonArrayNotContainJsonObject = true;
                        break;
                    }
                }
                if (numberOfEmptyJsonArrayElements == jsonArray.size()) {
                    //remove json array parent if all its children are empty
                    fieldsToStripOffFromPayload.add(field);
                }

                if (doesJsonArrayNotContainJsonObject) {
                    if (absoluteField.startsWith(basetypeName) && !storedFields.contains(absoluteField)) {
                        Object currentValueOfField = jsonObject.getValue(field);
                        fieldsToStripOffFromPayload.add(field);

                        /***
                         * Custom Attributes from payload will always end up here,
                         * Since the stored field set is created from es mapping which
                         * has the custom attribute with process network id.
                         * But the payload custom attribute does not have that!
                         *
                         * Since we land here only if absoluteField.startsWith(basetypeName),
                         * absoluteFieldFromPayloadWithoutLeafAttr should always contain a Dot(.)
                         * and return a valid result
                         */
                        String absoluteFieldFromPayloadWithoutLeafAttr =
                                absoluteField.split("\\." + field)[0];
                        if (isFieldACustomAttribute(absoluteFieldFromPayloadWithoutLeafAttr,
                                field, isProviderNameSetForSubtype)) {
                            try {
                                storedFields
                                        .stream()
                                        .filter(sf -> sf.endsWith(field))
                                        .map(storedFieldFromEsMapping -> {
                                            /***
                                             * The above filter ensures that storedFieldFromEsMapping
                                             * should contain the "." we require below and also
                                             * is required for optimizing performance.
                                             */
                                            String[] storedFieldSplits =
                                                    storedFieldFromEsMapping.split("\\.");
                                            String leafAttributeFromEsMapping =
                                                    storedFieldSplits[storedFieldSplits.length - 1];
                                            String pathTillLeafNodeInEsMapping =
                                                    storedFieldFromEsMapping
                                                            .split("\\." + leafAttributeFromEsMapping)[0];

                                            return Pair.of(pathTillLeafNodeInEsMapping,
                                                    leafAttributeFromEsMapping);
                                        })
                                        .filter((pair) ->
                                                doesPayloadFieldMatchWithEsMapping(subtypeName,
                                                        field, absoluteFieldFromPayloadWithoutLeafAttr,
                                                        pair.getRight(), pair.getLeft(),
                                                        isProviderNameSetForSubtype))
                                        .findFirst()
                                        .ifPresent(foundSubtype ->
                                                customAttrToAddToPayloadWithESMappingPrefix
                                                .put(foundSubtype.getRight(),
                                                                currentValueOfField));
                            } catch (Exception ex) {
                                throw new InternalException(String.format("Something went wrong while performing "
                                        + "payload strip off on field: %s", field), ex);
                            }
                        }
                    }
                }
            } else {
                // This field is not valid, remove it from the object
                // Skip top level (metadata fields)
                if (absoluteField.startsWith(basetypeName) && !storedFields.contains(absoluteField)) {
                    Object currentValueOfField = jsonObject.getValue(field);
                    fieldsToStripOffFromPayload.add(field);

                    /***
                     * Custom Attributes from payload will always end up here,
                     * Since the stored field set is created from es mapping which
                     * has the custom attribute with process network id.
                     * But the payload custom attribute does not have that!
                     *
                     * Since we land here only if absoluteField.startsWith(basetypeName),
                     * absoluteFieldFromPayloadWithoutLeafAttr should always contain a Dot(.)
                     * and return a valid result.
                     */
                    String absoluteFieldFromPayloadWithoutLeafAttr =
                            absoluteField.split("\\." + field)[0];
                    if (isFieldACustomAttribute(absoluteFieldFromPayloadWithoutLeafAttr,
                            field, isProviderNameSetForSubtype)) {
                        try {
                            storedFields
                                    .stream()
                                    .filter(sf -> sf.endsWith(field))
                                    .map(storedFieldFromEsMapping -> {
                                        /***
                                         * The above filter ensures that storedFieldFromEsMapping
                                         * should contain the "." we require below and also
                                         * is required for optimizing performance.
                                         */
                                        String[] storedFieldSplits =
                                                storedFieldFromEsMapping.split("\\.");
                                        String leafAttributeFromEsMapping =
                                                storedFieldSplits[storedFieldSplits.length - 1];
                                        String pathTillLeafNodeInEsMapping =
                                                storedFieldFromEsMapping
                                                        .split("\\." + leafAttributeFromEsMapping)[0];
                                        
                                        return Pair.of(pathTillLeafNodeInEsMapping,
                                                leafAttributeFromEsMapping);
                                    })
                                    .filter((pair) ->
                                            doesPayloadFieldMatchWithEsMapping(subtypeName,
                                                    field, absoluteFieldFromPayloadWithoutLeafAttr,
                                                    pair.getRight(), pair.getLeft(),
                                                    isProviderNameSetForSubtype))
                                    .findFirst()
                                    .ifPresent(foundSubtype -> customAttrToAddToPayloadWithESMappingPrefix
                                            .put(foundSubtype.getRight(),
                                                    currentValueOfField));
                        } catch (Exception ex) {
                            throw new InternalException(String.format("Something went wrong while performing "
                                    + "payload strip off on field: %s", field), ex);
                        }
                    }
                }
            }
        }
        //We cant modify the json object while iterating over it.
        //And because we are inside a nested jsonobject its
        //not as easy to switch between an input and output json object.
        //so do the modifications out of the loop.
        fieldsToStripOffFromPayload
                .stream()
                .forEach(field -> {
                    contextLogger.debug("Stripping off field: " + field);
                    jsonObject.remove(field);
                });
        customAttrToAddToPayloadWithESMappingPrefix.entrySet()
                .stream().forEach(entry -> {
                    contextLogger.debug("jsonObject put on key {} with value {}: ",
                            entry.getKey(), entry.getValue());
                    jsonObject.put(entry.getKey(),
                            entry.getValue());
                });
        return jsonObject;
    }

    /***
     * It returns true for all the following cases:
     * a. Custom Attribute at the data level 1.
     * baseSchemaId.ext_TLID_customAttr/baseSchemaId.ext_customAttr
     *
     * b. Custom Attribute at the standard type def.
     * baseSchemaId.address.ext_TL_customAttr/baseSchemaId.address.ext_customAttr
     *
     * c. Custom/Standard Attribute at the custom type def.
     * *** Standard attribute at customtypedef is considered custom only ***
     * *** when isProviderNameSetForSubtype=true ***
     * baseSchemaId.ext_TL_address.ext_TL_customAttr/baseSchemaId.ext_address.ext_customAttr
     * baseSchemaId.ext_TL_address.zipcode
     * @return true for all above matches. Else false.
     */
    private static Boolean isFieldACustomAttribute(String absoluteFieldFromPayloadWithoutLeafAttr,
                                                   String leafFieldFromPayload,
                                                   Boolean isProviderNameSetForSubtype) {
        return leafFieldFromPayload != null
                && leafFieldFromPayload.startsWith(CUSTOM_ATTRIBUTE_PREFIX)
                || (isProviderNameSetForSubtype //evaluate isFieldPartOfCustomTypeDef only for Gen2.
                && isFieldPartOfCustomTypeDef(absoluteFieldFromPayloadWithoutLeafAttr));
    }

    /***
     * This will be called only for subtypes with providername set in redis(Gen 2).
     * This will match if the path till the leaf attribute in the payload
     * is a custom type def.
     * @param absoluteFieldFromPayloadWithoutLeafAttr path till the leaf in payload.
     * @return true or false.
     */
    private static Boolean isFieldPartOfCustomTypeDef(String absoluteFieldFromPayloadWithoutLeafAttr) {
        String regexToMatchCustomTypeDef = "\\.(ext_){1}";
        Pattern pattern = Pattern.compile(regexToMatchCustomTypeDef);
        Matcher matcher = pattern.matcher(absoluteFieldFromPayloadWithoutLeafAttr);
        return matcher.find();
    }

    /***
     * This function evaluates if the field from the es mapping matches exactly with the field from the
     * payload, and only then do we take the decision whether to strip off the field or not.
     * Because we're performing this on data being written - we are extra careful here.
     * @param subTypeNameInPayload The exact subtype name sent in the payload.
     * @param leafFieldNameInPayload The ext_customField or ext_TLID_customField from the payload.
     * @param absFieldWithoutLeafAttrInPayload The path at which the leafFieldNameInPayload is located in payload.
     * @param leafFieldNameInESMapping The processnetworkid_ext_SubTypeA_ext_customField or
     *                                 ext_TLID_SubTypeA#ext_TLID_customField from the ES Mapping.
     * @param absFieldWithoutLeafAttrInESMapping The path at which the
     *                                           leafFieldNameInESMapping is located in ES Mapping.
     * @param isProviderNameSetForSubtype This is captured from redis call to the SMDM CUSTOMIZATION TABLE.
     * @return returns true or false.
     */
    private static Boolean doesPayloadFieldMatchWithEsMapping(String subTypeNameInPayload,
                                                              String leafFieldNameInPayload,
                                                              String absFieldWithoutLeafAttrInPayload,
                                                              String leafFieldNameInESMapping,
                                                              String absFieldWithoutLeafAttrInESMapping,
                                                              Boolean isProviderNameSetForSubtype) {
        String separator;
        if (isProviderNameSetForSubtype) {
            //Identifies Gen 2 subtypes
            separator = "#";
        } else {
            //Identifies Traditional subtypes
            separator = "_";
        }

        return absFieldWithoutLeafAttrInESMapping
                .equals(absFieldWithoutLeafAttrInPayload)
                && (leafFieldNameInESMapping
                .endsWith(subTypeNameInPayload
                        + separator
                        + leafFieldNameInPayload));
    }
}
