package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchActionType;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.indices.GetIndexTemplatesRequest;
import org.elasticsearch.client.indices.GetIndexTemplatesResponse;
import org.elasticsearch.client.indices.GetMappingsRequest;
import org.elasticsearch.client.indices.IndexTemplatesExistRequest;
import org.elasticsearch.client.indices.PutIndexTemplateRequest;
import org.elasticsearch.client.indices.PutMappingRequest;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.common.xcontent.XContentFactory;
import org.elasticsearch.common.xcontent.XContentType;

import java.io.File;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.apache.commons.lang3.StringUtils.isEmpty;

public class ElasticsearchUtils {

    /**
     * Load Elasticsearch mapping from schema repo or local path into Elasticsearch server
     *
     * @param restHighLevelClient   Elasticsearch Java REST High Level Client
     * @param vertx                 vertx instance
     * @param appName               Application name
     * @param contextLogger         contextLogger
     * @return Responses for mapping loading operations {@code List<{@link AcknowledgedResponse}>}
     */
    public static List<AcknowledgedResponse> loadElasticsearchMapping(RestHighLevelClient restHighLevelClient,
                                                                      Vertx vertx,
                                                                      String appName,
                                                                      ContextLogger contextLogger) {
        return getElasticsearchMapping(vertx, appName, contextLogger).stream()
                .flatMap(mapping ->
                        Arrays.stream(ESIndexTypeEnum.values()).distinct()
                                .map(type -> makeMappingRequest(type, mapping, restHighLevelClient, contextLogger)))
                .collect(Collectors.toList());

    }

    /**
     * Get Elasticsearch mappings from both SchemaRepo and elasticsearch/mappings if exists
     *
     * @param vertx            Vertx instance
     * @param appName          Application name
     * @param contextLogger    contextLogger
     * @return List of elasticsearch mapping files content
     */
    public static List<String> getElasticsearchMapping(Vertx vertx, String appName, ContextLogger contextLogger) {
        List<String> esMapping = SchemasRepo.getInstance(vertx, contextLogger)
                .getESMappingsForApp(appName);

        // disable indexing fields not yet specified in the mapping
        esMapping.add("{\"dynamic\": \"strict\"}");
        return esMapping;
    }

    /**
     * Retrieves the Elasticsearch mapping stored field set for a given schema Id, subTypeName and application name.
     *
     * @param appName       The Name of the application
     * @param baseSchemaId  schemaId sent in the request
     * @param solutionId    solutionId from the application running on this kernel
     * @param subTypeName   Subtype sent in the request
     * @param contextLogger Instance to log messages
     * @param rcl Redis Client to query SMDM Customization Table
     * @param indexType The index type for which this ES request is being processed.
     * @param restHighLevelClient ES client to later push the mapping to opensearch.
     * @return a {@code Maybe} object representing the stored field set for the mapping, or an empty
     */
    public static Maybe<Set<Pair<String, Boolean>>> getESMappingFieldSet(String appName, String baseSchemaId,
                                                                String subTypeName, String solutionId,
                                                                ContextLogger contextLogger,
                                                                Single<TLRedisClient> rcl,
                                                                ESIndexTypeEnum indexType,
                                                                RestHighLevelClient restHighLevelClient) {
        return ElasticsearchMappingCache.getElasticsearchMappingCacheEntry(appName, baseSchemaId,
                subTypeName, solutionId, contextLogger, rcl, indexType, restHighLevelClient)
                .map(localCacheEntry -> localCacheEntry.getMappingFieldsSet());
    }


    /***
     * This method will push the mapping to the specified indextype in opensearch. Then check if template exists
     * for that particular index and updates the mapping in the template too.
     * @param type Index to which the mapping should be pushed.
     * @param mapping The ES Mapping to be pushed.
     * @param restHighLevelClient The ES Client used to push the mapping.
     * @param contextLogger Logger.
     * @return Response.
     */
    public static AcknowledgedResponse makeMappingRequest(ESIndexTypeEnum type,
                                                           String mapping,
                                                           RestHighLevelClient restHighLevelClient,
                                                           ContextLogger contextLogger) {
        return Try.of(() -> {
            PutMappingRequest request = new PutMappingRequest(BaseElasticsearchClient
                    .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.WRITE));
            request.source(mapping, XContentType.JSON);
            var response = restHighLevelClient.indices().putMapping(request, RequestOptions.DEFAULT);

            GetMappingsRequest getMappingsRequest = new GetMappingsRequest()
                    .indices(BaseElasticsearchClient
                            .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.WRITE));
            var getMappingsResponse = restHighLevelClient.indices()
                    .getMapping(getMappingsRequest, RequestOptions.DEFAULT);
            var mappingMetadata = getMappingsResponse.mappings().values().stream().findFirst().get();
            var mappingFromServer = mappingMetadata.getSourceAsMap();

            var indexTemplate = BaseElasticsearchClient.getIndexByType(type) + "_template";
            IndexTemplatesExistRequest indexTemplatesExistRequest =
                    new IndexTemplatesExistRequest(indexTemplate);
            boolean indexTemplateExists = restHighLevelClient.indices().existsTemplate(indexTemplatesExistRequest,
                    RequestOptions.DEFAULT);

            if (indexTemplateExists) {
                GetIndexTemplatesRequest getIndexTemplatesRequest = new GetIndexTemplatesRequest(indexTemplate);
                GetIndexTemplatesResponse getTemplatesResponse = restHighLevelClient
                        .indices()
                        .getIndexTemplate(getIndexTemplatesRequest, RequestOptions.DEFAULT);

                if (getTemplatesResponse.getIndexTemplates().size() == 1) {
                    var templateFromServer = getTemplatesResponse.getIndexTemplates().get(0);
                    var aliasesFromServer = templateFromServer.aliases()
                            .get(BaseElasticsearchClient
                                    .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.READ))
                            .toXContent(XContentFactory.jsonBuilder().startObject(), AliasMetadata.EMPTY_PARAMS)
                            .endObject();

                    PutIndexTemplateRequest putIndexTemplateRequest = new PutIndexTemplateRequest(indexTemplate);
                    putIndexTemplateRequest.settings(templateFromServer.settings());
                    putIndexTemplateRequest.patterns(templateFromServer.patterns());
                    putIndexTemplateRequest.aliases(aliasesFromServer);
                    putIndexTemplateRequest.mapping(mappingFromServer);
                    response = restHighLevelClient
                            .indices()
                            .putTemplate(putIndexTemplateRequest, RequestOptions.DEFAULT);

                }
            }
            return response;
        }).getOrElseGet(ex -> {
            contextLogger.error("Exception thrown when writing Elasticsearch mapping " + mapping, ex);
            throw new ElasticsearchInitializationException("Cannot initialize Elasticsearch mappings", ex);
        });
    }

    /**
     * Load files from a directory into a list of Pair of Strings. Left is the file name and Right is the file content
     *
     * @param directoryPath Path to the directory
     * @param contextLogger contextLogger
     * @return {@code Try<List<Pair<String, String>>>}
     */
    public static Try<List<Pair<String, String>>> loadFilesInDirectory(String directoryPath,
                                                                       ContextLogger contextLogger) {
        return Try.of(() -> {
            File jarFile = new File(ElasticsearchUtils.class
                    .getProtectionDomain()
                    .getCodeSource()
                    .getLocation()
                    .getPath());

            List<String> fileNames = new ArrayList<>();
            if (jarFile.isFile()) {  // Run with JAR file
                JarFile jar = new JarFile(jarFile);
                Enumeration<JarEntry> entries = jar.entries(); //gives ALL entries in jar
                while (entries.hasMoreElements()) {
                    String name = entries.nextElement().getName();
                    if (name.startsWith(directoryPath.replaceAll("^/+", "") + "/")
                            && name.endsWith(".json")) { //filter according to the path
                        fileNames.add(name.substring(name.lastIndexOf("/") + 1));
                    }
                }
                jar.close();
            } else {
                try (InputStream resourceStream = ElasticsearchUtils.class
                        .getResourceAsStream(directoryPath)) {
                    fileNames = IOUtils.readLines(resourceStream, Charset.defaultCharset());
                }
            }

            return fileNames
                    .stream()
                    .map(fileName ->
                            Try.of(() -> {
                                String fileContent = IOUtils.toString(
                                        ElasticsearchUtils.class
                                                .getResourceAsStream(directoryPath + "/" + fileName),
                                        Charset.defaultCharset());
                                return Pair.of(fileName, fileContent);
                            }).getOrElseGet(ex -> {
                                contextLogger.error("Exception thrown when loading file "
                                        + fileName, ex);
                                throw new ElasticsearchInitializationException(
                                        "Cannot load Elasticsearch schemas or mappings");
                            })
                    )
                    .collect(Collectors.toList());
        });
    }

    /**
     * This will remove the prefix like PN_ext_subTypeNAme from custom attributes provided in queryObject
     * from the provided source from search response
     * @param source source String from search response
     * @return modified source string
     */
    public static String revertCustomAttributeSubstitution(String source) {
        String regex = "\"((?:\\w|-)+_)(ext_+[\\w-]+)\"\\s*:";
        Pattern pattern = Pattern.compile(regex);
        Matcher matcher = pattern.matcher(source);
        while (matcher.find()) {
            source = source.replace(matcher.group(),"\"" + matcher.group()
                    .substring(matcher.group().lastIndexOf("ext_")));
        }
        return source;
    }

    /**
     * It adds PN_ext_subTYpe prefix to custom attribute provided in queryObject
     * @param queryObject The object containing the query.
     * @param logger The logger to record any errors or important information.
     * @param   processNetworkIdToSubstitute PN to substitute
     * @return String updated queryStringQuery
     * @throws InternalServerErrorException If there is an internal server error.
     * @throws BadRequestException If the query does not contain incorrect parameters.
     */
    public static String performCustomAttributeSubstitution(QueryObject queryObject,
                                                            ContextLogger logger,
                                                            String processNetworkIdToSubstitute) throws
            InternalServerErrorException, BadRequestException {

        AtomicReference<String> updatedQuerStringQuery = new AtomicReference<>();
        //Do not allow to move ahead if processNetworkIdToSubstitute is null / empty.

        if (processNetworkIdToSubstitute.isBlank()) {
            throw new InternalServerErrorException("OS_SUBTYPE: processNetworkId to substitute for custom "
                    + "attribute is null");
        }

        if (queryObject.getQuery() != null) {
            updatedQuerStringQuery.set(queryObject.getQuery().getQueryStringQuery());
            if (!isEmpty(queryObject.getQuery().getQueryStringQuery())) {
                String subTypeNameToSubstitute =
                        getSubTypeNameFromQueryStringQuery(queryObject
                                .getQuery()
                                .getQueryStringQuery());
                Arrays.stream(getClauses(updatedQuerStringQuery.get()))
                        .forEach(clause -> {
                            updatedQuerStringQuery.set(updatedQuerStringQuery.get().replace(clause,
                                    substituteCustomAttrInternal(clause,
                                            processNetworkIdToSubstitute,
                                            subTypeNameToSubstitute,
                                            logger)));
                        });
            }

        } else {
            if (!isEmpty(queryObject.getQueryStringQuery())) {
                updatedQuerStringQuery.set(queryObject.getQueryStringQuery());
                String subTypeNameToSubstitute =
                        getSubTypeNameFromQueryStringQuery(queryObject
                                .getQueryStringQuery());
                Arrays.stream(getClauses(updatedQuerStringQuery.get()))
                        .forEach(clause -> {
                            updatedQuerStringQuery.set(updatedQuerStringQuery.get().replace(clause,
                                    substituteCustomAttrInternal(clause,
                                            processNetworkIdToSubstitute,
                                            subTypeNameToSubstitute,
                                            logger)));
                        });
            }
        }
        return updatedQuerStringQuery.get();
    }

    private static String substituteCustomAttrInternal(String stringFromQuery,
                                              String processNetworkIdToSubstitute,
                                              String subTypeNameToSubstitute,
                                              ContextLogger contextLogger) {
        String customAttrFromClause =
                getCustomAttributeFromClause(stringFromQuery);
        if (StringUtils.isNotEmpty(customAttrFromClause)) {
            String attributeToSubstitute = processNetworkIdToSubstitute + "_"
                    + subTypeNameToSubstitute + "_"
                    + customAttrFromClause;
            contextLogger.debug("OS_SUBTYPE: Query: Before Substitution {}",
                    stringFromQuery);

            stringFromQuery = stringFromQuery.replace(customAttrFromClause,
                    attributeToSubstitute);

            contextLogger.debug("OS_SUBTYPE: Query: After Substitution {}",
                    stringFromQuery);
        }
        return stringFromQuery;
    }

    /***
     * This regex match makes sure that:
     * a. Subtype name which itself has an ext_ isnt considered an custom attribute name.
     * b. CustomTypeDefs which also have an ext_ aren't going to be considered attribute names.
     * Only left level custom attributes should be part of the output
     *
     * @param clause The clause from ES Query
     * @return Returns valid attribute name if it exists.
     *         Else returns empty string if the clause doesn't contain a custom attribute
     */
    private static String getCustomAttributeFromClause(String clause) {
        String regex = "\\.{1}(ext_){1}[\\w\\d]+[:\\s]+";
        Pattern pattern = Pattern.compile(regex);
        Matcher matcher = pattern.matcher(clause);
        String matchedCustAttr = matcher.find() ? matcher.group() : new String();

        //Finally, The Dot, spaces and : are removed from
        //the final attribute name if it exists.
        return matchedCustAttr.replaceAll("[:\\.\\s]*", "");
    }

    /**
     * It searchs for subType field and its in queryStringQuery and returns appropriate value based on conditions
     * @param queryStringQuery queryStringQuery
     * @return subType value
     * @throws BadRequestException if invalid combinations of subType passed
     */
    private static String getSubTypeNameFromQueryStringQuery(String queryStringQuery) throws BadRequestException {
        String findSubtypeRegex = "(subType){1}[\\s]*(:){1}[\\s]*[-\\d\\w()\\\"]+[\\s]*";
        Pattern pattern = Pattern.compile(findSubtypeRegex);
        Matcher matcher = pattern.matcher(queryStringQuery);
        String finalSubtypeValue = null;
        while (matcher.find()) {
            String matchedValue = matcher.group();
            if (StringUtils.isNotEmpty(matchedValue) && !matchedValue.contains(":")) {
                //Something went wrong
                return BaseWorldviewClient.QUERY_ALL_SUBTYPE;
            }
            String subTypeValue = matcher.group().split(":")[1];

            //A. Handle Explicit Error Conditions.
            if (subTypeValue == null) {
                //subTypeValue shouldn't be null here.
                return BaseWorldviewClient.QUERY_ALL_SUBTYPE;
            } else if (subTypeValue.trim().startsWith("(")) {
                //this operation is currently not supported.
                throw new BadRequestException("This format of querying is not currently supported for subType. "
                        + "The correct usage would be - subType: ext_testSubtype");
            } else if (finalSubtypeValue != null && (subTypeValue.trim().equals("null")
                    || finalSubtypeValue.trim().equals("null")) && !finalSubtypeValue.equals(subTypeValue.trim())) {
                //if subtype null is part of another query it cant be not-null here.
                throw new BadRequestException("Querying for documents with valid subtype "
                        + "and documents with null/nonexistent subtype at the same time is not currently supported");
            }

            //B. Handle Multiple Subtype Scenario
            if (finalSubtypeValue != null) {
                return BaseWorldviewClient.QUERY_ALL_SUBTYPE;
            }
            finalSubtypeValue = subTypeValue.trim();
        }

        if (finalSubtypeValue != null) {
            //C. Handle Single Valid Subtype Scenario (this includes explicit null query -
            //which invokes mustnot)
            return finalSubtypeValue;
        } else {
            //D. Handle Non-existent Subtype Scenario
            return BaseWorldviewClient.QUERY_ALL_SUBTYPE;
        }
    }

    /**
     * Extracts clauses from the input string.
     *
     * @param input the input string
     * @return an array of  clauses
     */
    public static String[] getClauses(String input) {
        String regex = "(?<=\\s|^)(?:\"(?:\\\\\"|[^\"])+\"|[^\"\\s])+\\s*:\\s*(?:\"(?:\\\\\"|[^\"])+\"|[^\"\\s])+";
        Pattern pattern = Pattern.compile(regex);
        Matcher matcher = pattern.matcher(input);
        List<String> clauses = new ArrayList<>();
        while (matcher.find()) {
            clauses.add(matcher.group());
        }
        return clauses.toArray(String[]::new);
    }
}
