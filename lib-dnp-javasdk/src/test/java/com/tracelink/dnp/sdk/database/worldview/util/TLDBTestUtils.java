package com.tracelink.dnp.sdk.database.worldview.util;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.query.Filters;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.client.result.ReadResultEntry;
import com.tracelink.wv.client.result.WorldviewBatchWriteResult;
import com.tracelink.wv.client.result.WriteResultEntry;
import com.tracelink.wv.utils.common.model.misc.Metadata;
import com.tracelink.wv.utils.common.util.Guid;
import io.reactivex.Single;
import org.mockito.ArgumentMatchers;
import org.powermock.api.mockito.PowerMockito;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.randomKey;
import static org.junit.Assert.assertTrue;

/**
 * Utils class for TLDB related unit tests
 */
public class TLDBTestUtils {

    public static final String DNP_USER = ResourceUtils.loadResource("/data/tldb/dnp-user.json");
    public static final String DNP_USER_SCHEMA_ID = "wv:dnp-user-schema";
    public static final String DNP_USER_NAME_INDEX = "index-username";

    public static final String DOG_LUCENE = ResourceUtils.loadResource("/data/tldb/dog-lucene.json");
    public static final String DOG_LUCENE_SCHEMA_ID = "wv:lucene:v1.json";
    public static final String DOG_LUCENE_WEIGHT_INDEX = "index-weight";

    public static List<String> generateRandomDnpUsers(int num) {
        List<String> list = new ArrayList<>();
        for (int i = 0; i < num; i++) {
            list.add(randomDnpUser());
        }
        return list;
    }

    public static List<String> generateRandomDnpUsersWithName(int num, String name) {
        List<String> list = new ArrayList<>();
        for (int i = 0; i < num; i++) {
            list.add(randomDnpUserWithName(name));
        }
        return list;
    }

    public static String randomDnpUser() {
        // Set a random ID
        String s = DNP_USER.replaceFirst("ID_PLACEHOLDER", Guid.type1());
        // Set a random name
        return s.replaceFirst("NAME_PLACEHOLDER", Guid.type1());
    }

    /**
     * Get a list of keys for the records fetched.
     * @param readResult from API
     * @return a list of keys
     */
    public static List<String> getSortedPrimaryKeysFromReadResult(ReadResult readResult) {
        List<String> list = readResult.documents().stream()
                .map(document -> document.primaryKey().get()).collect(Collectors.toList());
        list.sort(String::compareTo);
        return list;
    }

    /**
     * Get a list of keys for the records written.
     * @param writeResult from API
     * @return a list of keys
     */
    public static List<String> getSortedPrimaryKeysFromWriteResult(WriteResult writeResult) {
        List<String> list = writeResult.documents().stream()
                .map(document -> document.primaryKey()).collect(Collectors.toList());
        list.sort(String::compareTo);
        return list;
    }

    /**
     * Check if two list of versions are differed by a given value
     * @param v1 old keys
     * @param v2 updated keys
     * @param diff between oldKey and updated keys
     * @return true if they are differed by given value, false otherwise
     */
    public static boolean versionsUpdatedCorrectly(List<Integer> v1, List<Integer> v2, int diff) {
        assertTrue(v1.size() == v2.size());
        for (int i = 0; i < v1.size(); i++) {
            if (v1.get(i) + diff != v2.get(i)) return false;
        }
        return true;
    }

    /**
     * Update a doc's version to oldVersion + 1
     * @param doc to be updated
     * @return updated doc
     */
    public static String updateVersionByOne(String doc) {
        return doc.replaceFirst("\"dataVersion\": 0", "\"dataVersion\": 1");
    }

    /**
     * Update a list of docs' versions to oldVersion + 1
     * @param oldDocs to be updated
     * @return updated docs
     */
    public static List<String> updateVersionByOne(List<String> oldDocs) {
        return oldDocs.stream().map(oldDoc -> updateVersionByOne(oldDoc)).collect(Collectors.toList());
    }

    public static String randomDnpUserWithName(String name) {
        // Set a random ID
        String s =  DNP_USER.replaceFirst("ID_PLACEHOLDER", Guid.type1());
        // Set a random name
        return s.replaceFirst("NAME_PLACEHOLDER", name);
    }

    /**
     * NOTE: This method is getting the version with fixed digits. Make sure the digits of version is correct
     * if test fails.
     * @param payload from WriteResult
     * @param digits of the version
     * @return the version that is extracted from payload
     */
    public static int getVersionFromReadResultPayload(String payload, int digits) {
        String dataVersionStr = "\"dataVersion\":";
        int startIndex = payload.indexOf(dataVersionStr) + dataVersionStr.length();
        return Integer.parseInt(payload.substring(startIndex, startIndex + digits));
    }

    /**
     * Validate if two keys list are having same values
     *
     * @param keys1 to be checked
     * @param keys2 to be checked
     * @return true if they have same values, false otherwise
     */
    public static boolean sameValueKeys(List<String> keys1, List<String> keys2) {
        if (keys1.size() != keys2.size()) return false;
        keys1.sort(String::compareTo);
        keys2.sort(String::compareTo);
        for (int i = 0; i < keys1.size(); i++) {
            if (!keys1.get(i).equals(keys2.get(i))) return false;
        }
        return true;
    }

    /**
     * Build a EQ query which is querying DNP_USER by index name equals to a given value
     * @param indexValue name of the document
     * @param pagingInfo of the query
     * @param pageSize of the query
     * @return built query
     */
    public static Query buildSimpleDnpUserNameEQQuery(String indexValue, String pagingInfo, int pageSize) {
        Query query = Filters.query(Filters.equal(DNP_USER_SCHEMA_ID, DNP_USER_NAME_INDEX, indexValue));
        query.setPagingInfo(pagingInfo);
        query.setMaximumResults(pageSize);
        return query;
    }

    public static List<String> generateRandomWeightDogLuceneWithName(int num, String name) {
        List<String> res = new ArrayList<>();
        for (int i = 0; i < num; i++) {
            res.add(randomDogLuceneWithName(name));
        }
        return res;
    }

    public static String randomDogLuceneWithName(String name) {
        // Set a random ID
        String s = DOG_LUCENE.replaceFirst("ID_PLACEHOLDER", Guid.type1());
        // Set a random name
        s = s.replaceFirst("NAME_PLACEHOLDER", name);
        int age = ThreadLocalRandom.current().nextInt(0,  11);
        return s.replaceFirst("\"WEIGHT_PLACEHOLDER\"", age + "");
    }

    public static com.tracelink.wv.client.result.ReadResult getMockInternalReadResult(String payload) {
        ReadResultEntry entry = new ReadResultEntry(Guid.type1(), payload,
                Metadata.builder().setDbTxId(1).setDataVersion(1).build());
        com.tracelink.wv.client.result.ReadResult result =
                com.tracelink.wv.client.result.ReadResult.builder().addPrimaryKey(Guid.type1()).build();
        result.getDocuments().set(0, entry);
        return result;
    }

    public static void mockTLDBClientRxInit() {
        TLDBDelegator delegator = PowerMockito.mock(TLDBDelegator.class);
        PowerMockito.when(delegator.initDbInstance(ArgumentMatchers.any(ContextLogger.class)))
                .thenReturn(Single.just(delegator));
        TLDBDelegator.Builder builder = PowerMockito.spy(TLDBDelegator.builder());
        PowerMockito.when(builder.build()).thenReturn(delegator);
        PowerMockito.mockStatic(TLDBDelegator.class);
        PowerMockito.when(TLDBDelegator.builder()).thenReturn(builder);
    }

    public static Single<com.tracelink.wv.client.result.WriteResult> getPositiveDbSaveForNegativeTest() {
        return Single.just(
                com.tracelink.wv.client.result.WriteResult.builder().withEntry(WriteResultEntry.builder()
                        .withPrimaryKey(Guid.type1())
                        .withPayload(Guid.type1())
                        .withMetadata(Metadata.builder().setDbTxId(1).setDataVersion(1).build())
                        .build()).build());
    }

    public static Single<com.tracelink.wv.client.result.WorldviewBatchWriteResult> getPositiveBatchSaveForNegativeTest() {
        WriteResultEntry wre = WriteResultEntry.builder()
                .withPrimaryKey(Guid.type1())
                .withPayload(Guid.type1())
                .withMetadata(Metadata.builder().setDbTxId(1).setDataVersion(1).setSchemaId("schemaId").build())
                .build();
//        WorldviewBatchWriteResultImpl dnpBatchWriteResult = new WorldviewBatchWriteResultImpl(WorldviewBatchWriteResult.builder().addDocument(wre).build());
        return Single.just(WorldviewBatchWriteResult.builder().addDocument(wre).build());
    }

    public static com.tracelink.wv.client.result.WorldviewBatchWriteResult getBatchInsertWriteResult() {
        WriteResultEntry wre = WriteResultEntry.builder()
                .withPrimaryKey("test#123")
                .withPayload("{\"123\": 123}")
                .withMetadata(Metadata.builder().setDbTxId(1).setDataVersion(1).setSchemaId("schemaId").build())
                .build();
        WriteResultEntry wre2 = WriteResultEntry.builder()
                .withPrimaryKey("test#456")
                .withPayload("{\"123\": 456}")
                .withMetadata(Metadata.builder().setDbTxId(1).setDataVersion(1).setSchemaId("schemaId").build())
                .build();
        return com.tracelink.wv.client.result.WorldviewBatchWriteResult.builder()
                .addDocument(wre)
                .addDocument(wre2)
                .build();
    }

    public static com.tracelink.wv.client.result.WorldviewBatchWriteResult getSingleWriteResult() {
        WriteResultEntry wre = WriteResultEntry.builder()
                .withPrimaryKey("123")
                .withPayload("{\"123\": 123}")
                .withMetadata(Metadata.builder().setDbTxId(1).setDataVersion(1).setSchemaId("schemaId").build())
                .build();
        return com.tracelink.wv.client.result.WorldviewBatchWriteResult.builder()
                .addDocument(wre)
                .build();
    }

    public static com.tracelink.wv.client.result.WorldviewBatchWriteResult getBatchWriteResultWorkflowProcessing() {
        WriteResultEntry wre = WriteResultEntry.builder()
                .withPrimaryKey("test#123")
                .withPayload("{\"123\": 123}")
                .withMetadata(Metadata.builder().setDbTxId(1).setDataVersion(1).setSchemaId("schemaId").build())
                .build();
        WriteResultEntry wre2 = WriteResultEntry.builder()
                .withPrimaryKey("test#321")
                .withPayload("{\"123\": 321}")
                .withMetadata(Metadata.builder().setDbTxId(1).setDataVersion(1).setSchemaId("schemaId").build())
                .build();
        WriteResultEntry wre3 = WriteResultEntry.builder()
                .withPrimaryKey("test#789")
                .withPayload("{\"123\": 789}")
                .withMetadata(Metadata.builder().setDbTxId(1).setDataVersion(1).setSchemaId("schemaId").build())
                .build();
        WriteResultEntry wre4 = WriteResultEntry.builder()
                .withPrimaryKey("test#101")
                .withPayload("{\"123\": 101}")
                .withMetadata(Metadata.builder().setDbTxId(1).setDataVersion(1).setSchemaId("schemaId").build())
                .build();
        return com.tracelink.wv.client.result.WorldviewBatchWriteResult.builder()
                .addDocument(wre)
                .addDocument(wre2)
                .addDocument(wre3)
                .addDocument(wre4)
                .addDeleteKey("111")
                .addDeleteKey("111")
                .build();
    }

    public static String getRegularJson() {
        return "{\n"
                + "\t\"id\": \"123\",\n"
                + "\t\"dataVersion\": 1,\n"
                + "\t\"contextualOwnerId\": \"mockContextualOwnerId\",\n"
                + "\t\"objectType\": \"owner:type:v1\",\n"
                + "\t\"schemaId\": \"owner:type:v1\",\n"
                + "    \"data\": {\n"
                + "    \t\"stuff\": \"" + randomKey() + "\"\n"
                + "    }\n"
                + "}";
    }

    public static String getRegularJson2() {
        return "{\n"
                + "\t\"id\": \"321\",\n"
                + "\t\"dataVersion\": 1,\n"
                + "\t\"contextualOwnerId\": \"mockContextualOwnerId2\",\n"
                + "\t\"objectType\": \"workflow:object:v1\",\n"
                + "\t\"schemaId\": \"owner:type:v1\",\n"
                + "    \"data\": {\n"
                + "    \t\"stuff\": \"" + randomKey() + "\"\n"
                + "    }\n"
                + "}";
    }

    public static String jsonWithState(String baseState, String subState) {
        return "{\n"
                + "\t\"id\": \"123\",\n"
                + "\t\"dataVersion\": 1,\n"
                + "\t\"contextualOwnerId\": \"mockContextualOwnerId\",\n"
                + "\t\"objectType\": \"owner:type:v1\",\n"
                + "\t\"schemaId\": \"owner:type:v1\",\n"
                + "\t\"currentBaseState\": \"" + baseState + "\",\n"
                + "\t\"currentSubState\": \"" + subState + "\"\n"
                + "}";
    }

    public static String jsonWithNullState() {
        return "{\n"
                + "\t\"id\": \"123\",\n"
                + "\t\"dataVersion\": 1,\n"
                + "\t\"contextualOwnerId\": \"mockContextualOwnerId\",\n"
                + "\t\"objectType\": \"owner:type:v1\",\n"
                + "\t\"schemaId\": \"owner:type:v1\",\n"
                + "\t\"currentBaseState\": null,\n"
                + "\t\"currentSubState\": null"
                + "}";
    }

    public static String jsonWithState2(String baseState, String subState) {
        return "{\n"
                + "\t\"id\": \"456\",\n"
                + "\t\"dataVersion\": 1,\n"
                + "\t\"contextualOwnerId\": \"mockContextualOwnerId2\",\n"
                + "\t\"objectType\": \"workflow:object:v1\",\n"
                + "\t\"schemaId\": \"owner:type:v1\",\n"
                + "\t\"currentBaseState\": \"" + baseState + "\",\n"
                + "\t\"currentSubState\": \"" + subState + "\"\n"
                + "}";
    }

    public static String jsonWithState3(String baseState, String subState) {
        return "{\n"
                + "\t\"id\": \"123\",\n"
                + "\t\"dataVersion\": 1,\n"
                + "\t\"contextualOwnerId\": \"mockContextualOwnerId\",\n"
                + "\t\"objectType\": \"owner:type:v1\",\n"
                + "\t\"schemaId\": \"owner:type:v1\",\n"
                + "\t\"currentBaseState\": \"" + baseState + "\",\n"
                + "\t\"currentSubState\": \"" + subState + "\"\n"
                + "}";
    }

    public static String jsonWithState4(String baseState) {
        return "{\n"
                + "\t\"id\": \"123\",\n"
                + "\t\"dataVersion\": 1,\n"
                + "\t\"contextualOwnerId\": \"mockContextualOwnerId\",\n"
                + "\t\"objectType\": \"owner:type:v1\",\n"
                + "\t\"schemaId\": \"owner:type:v1\",\n"
                + "\t\"currentBaseState\": \"" + baseState + "\"\n"
                + "}";
    }

    public static String jsonWithState4(String baseState, String subState) {
        return "{\n"
                + "\t\"id\": \"101\",\n"
                + "\t\"dataVersion\": 1,\n"
                + "\t\"contextualOwnerId\": \"mockContextualOwnerId2\",\n"
                + "\t\"objectType\": \"workflow:object:v1\",\n"
                + "\t\"schemaId\": \"owner:type:v1\",\n"
                + "\t\"currentBaseState\": \"" + baseState + "\",\n"
                + "\t\"currentSubState\": \"" + subState + "\"\n"
                + "}";
    }

    public static String jsonWithSubTypeAndState(String baseState, String subState) {
        return "{\n"
                + "\t\"id\": \"123\",\n"
                + "\t\"dataVersion\": 1,\n"
                + "\t\"contextualOwnerId\": \"mockContextualOwnerId\",\n"
                + "\t\"objectType\": \"owner:type:v1\",\n"
                + "\t\"subType\": \"subType\",\n"
                + "\t\"schemaId\": \"owner:type:v1\",\n"
                + "\t\"currentBaseState\": \"" + baseState + "\",\n"
                + "\t\"currentSubState\": \"" + subState + "\"\n"
                + "}";
    }

    public static String deleteKey1() {
        return "mockObjectType#111";
    }

    public static String deleteKey2() {
        return "mockObjectType#222";
    }

    public static String baseWorkflowBlob() {
        return "{\"baseStates\":["
                + "{\"baseStateName\":\"firstState\",\"displayName\":\"displayFirst\"},"
                + "{\"baseStateName\":\"secondState\",\"displayName\":\"displaySecond\"},"
                + "{\"baseStateName\":\"thirdState\",\"displayName\":\"displayThird\"}],"
                + "\"transitions\":["
                + "{\"fromBaseState\":\"Begin\",\"toBaseState\":\"firstState\",\"displayName\":\"FIRST\","
                + "\"transitionDescription\":\"no\",\"transitionName\":\"transitionOne\"},"
                + "{\"fromBaseState\":\"firstState\",\"toBaseState\":\"secondState\",\"displayName\":\"SECOND\","
                + "\"transitionDescription\":\"plz\",\"transitionName\":\"transitionTwo\"},"
                + "{\"fromBaseState\":\"secondState\",\"toBaseState\":\"thirdState\",\"displayName\":\"THIRD\","
                + "\"transitionDescription\":\"fruit\",\"transitionName\":\"transitionThree\"}],"
                + "\"description\":\"Workflow test bonus (this is bonus)\",\"objectTypeId\":\"OBJECT_ID\","
                + "\"applicationId\":\"APP_ID\",\"baseWorkflowId\":\"WORKFLOW_ID\"}";
    }

    public static String baseWorkflowBlobMultipleStartingBaseStates() {
        return "{\"baseStates\":["
                + "{\"baseStateName\":\"firstState\",\"displayName\":\"displayFirst\"},"
                + "{\"baseStateName\":\"secondState\",\"displayName\":\"displaySecond\"},"
                + "{\"baseStateName\":\"thirdState\",\"displayName\":\"displayThird\"}],"
                + "\"transitions\":["
                + "{\"fromBaseState\":\"Begin\",\"toBaseState\":\"firstState\",\"displayName\":\"FIRST\","
                + "\"transitionDescription\":\"no\",\"transitionName\":\"transitionOne\"},"
                + "{\"fromBaseState\":\"Begin\",\"toBaseState\":\"firstSecondState\",\"displayName\":\"FIRSTSECOND\","
                + "\"transitionDescription\":\"no\",\"transitionName\":\"transitionOneSecond\"},"
                + "{\"fromBaseState\":\"firstState\",\"toBaseState\":\"secondState\",\"displayName\":\"SECOND\","
                + "\"transitionDescription\":\"plz\",\"transitionName\":\"transitionTwo\"},"
                + "{\"fromBaseState\":\"secondState\",\"toBaseState\":\"thirdState\",\"displayName\":\"THIRD\","
                + "\"transitionDescription\":\"fruit\",\"transitionName\":\"transitionThree\"}],"
                + "\"description\":\"Workflow test bonus (this is bonus)\",\"objectTypeId\":\"OBJECT_ID\","
                + "\"applicationId\":\"APP_ID\",\"baseWorkflowId\":\"WORKFLOW_ID\"}";
    }

    public static String subWorkflowBlob() {
        return "{\"subStates\":["
                + "{\"baseStateName\":\"firstState\",\"subStateName\":\"1\",\"displayName\":\"displayName1\"},"
                + "{\"baseStateName\":\"firstState\",\"subStateName\":\"2\",\"displayName\":\"displayName2\"}],"
                + "\"customTransitions\":["
                + "{\"fromBaseState\":\"firstState\",\"toBaseState\":\"secondState\","
                + "\"displayName\":\"customDisplay\",\"transitionDescription\":\"trans\",\"transitionName\":\"NAME\","
                + "\"fromSubState\":\"1\",\"toSubState\":\"2\",\"customTransitionConditions\":null,"
                + "\"customTransitionActions\":null}],\"subWorkflowId\":\"subWorkflowId\","
                + "\"connectedSolution\":\"connectedSolutionId\",\"baseWorkflowId\":\"baseWorkflowId\"}";
    }

    public static String baseWorkflowBlobWithDefaultState() {
        return "{\"baseStates\":["
                + "{\"baseStateName\":\"firstState\",\"displayName\":\"displayFirst\"},"
                + "{\"baseStateName\":\"secondState\",\"displayName\":\"displaySecond\"},"
                + "{\"baseStateName\":\"thirdState\",\"displayName\":\"displayThird\"}],"
                + "\"transitions\":["
                + "{\"fromBaseState\":\"Begin\",\"toBaseState\":\"firstState\",\"displayName\":\"FIRST\","
                + "\"transitionDescription\":\"no\",\"transitionName\":\"transitionOne\", \"isDefault\": \"true\"},"
                + "{\"fromBaseState\":\"Begin\",\"toBaseState\":\"secondStartState\",\"displayName\":\"SECOND START\","
                + "\"transitionDescription\":\"no\",\"transitionName\":\"transitionSecondStart\", "
                + "\"isDefault\": \"false\"},"
                + "{\"fromBaseState\":\"firstState\",\"toBaseState\":\"secondState\",\"displayName\":\"SECOND\","
                + "\"transitionDescription\":\"plz\",\"transitionName\":\"transitionTwo\"},"
                + "{\"fromBaseState\":\"secondState\",\"toBaseState\":\"thirdState\",\"displayName\":\"THIRD\","
                + "\"transitionDescription\":\"fruit\",\"transitionName\":\"transitionThree\"}],"
                + "\"description\":\"Workflow test bonus (this is bonus)\",\"objectTypeId\":\"OBJECT_ID\","
                + "\"applicationId\":\"APP_ID\",\"baseWorkflowId\":\"WORKFLOW_ID\"}";
    }

    public static String subWorkflowBlobWithDefaultStartState() {
        return "{\"subStates\":["
                + "{\"baseStateName\":\"firstState\",\"subStateName\":\"1\",\"displayName\":\"displayName1\", \"isDefaultStartingSubState\":\"true\", \"startingSubState\":\"true\"},"
                + "{\"baseStateName\":\"firstState\",\"subStateName\":\"2\",\"displayName\":\"displayName2\", \"isDefaultStartingSubState\":\"false\", \"startingSubState\":\"true\"}],"
                + "\"customTransitions\":["
                + "{\"fromBaseState\":\"firstState\",\"toBaseState\":\"secondState\","
                + "\"displayName\":\"customDisplay\",\"transitionDescription\":\"trans\",\"transitionName\":\"NAME\","
                + "\"fromSubState\":\"1\",\"toSubState\":\"2\",\"customTransitionConditions\":null,"
                + "\"customTransitionActions\":null}],\"subWorkflowId\":\"subWorkflowId\","
                + "\"connectedSolution\":\"connectedSolutionId\",\"baseWorkflowId\":\"baseWorkflowId\"}";
    }

    public static String subWorkflowBlobWithDefaultStartSubStateNotPresent() {
        return "{\"subStates\":["
                + "{\"baseStateName\":\"firstState\",\"subStateName\":\"1\",\"displayName\":\"displayName1\", \"startingSubState\":\"true\"},"
                + "{\"baseStateName\":\"firstState\",\"subStateName\":\"2\",\"displayName\":\"displayName1\", \"startingSubState\":\"true\"}],"
                + "\"customTransitions\":["
                + "{\"fromBaseState\":\"firstState\",\"toBaseState\":\"secondState\","
                + "\"displayName\":\"customDisplay\",\"transitionDescription\":\"trans\",\"transitionName\":\"NAME\","
                + "\"fromSubState\":\"1\",\"toSubState\":\"2\",\"customTransitionConditions\":null,"
                + "\"customTransitionActions\":null}],\"subWorkflowId\":\"subWorkflowId\","
                + "\"connectedSolution\":\"connectedSolutionId\",\"baseWorkflowId\":\"baseWorkflowId\"}";
    }

    public static String subWorkflowBlobSingleSubStateWithoutDefaultStartState() {
        return "{\"subStates\":["
                + "{\"baseStateName\":\"firstState\",\"subStateName\":\"1\",\"displayName\":\"displayName1\", \"startingSubState\":\"true\"}],"
                + "\"customTransitions\":["
                + "{\"fromBaseState\":\"firstState\",\"toBaseState\":\"secondState\","
                + "\"displayName\":\"customDisplay\",\"transitionDescription\":\"trans\",\"transitionName\":\"NAME\","
                + "\"fromSubState\":\"1\",\"toSubState\":\"2\",\"customTransitionConditions\":null,"
                + "\"customTransitionActions\":null}],\"subWorkflowId\":\"subWorkflowId\","
                + "\"connectedSolution\":\"connectedSolutionId\",\"baseWorkflowId\":\"baseWorkflowId\"}";
    }

    public static String subWorkflowBlobWithDefaultStartStateNotFromBaseState() {
        return "{\"subStates\":["
                + "{\"baseStateName\":\"SecondState\",\"subStateName\":\"1\",\"displayName\":\"displayName1\", \"isDefaultStartingSubState\":\"true\", \"startingSubState\":\"true\"},"
                + "{\"baseStateName\":\"SecondState\",\"subStateName\":\"2\",\"displayName\":\"displayName2\", \"isDefaultStartingSubState\":\"false\", \"startingSubState\":\"true\"}],"
                + "\"customTransitions\":["
                + "{\"fromBaseState\":\"firstState\",\"toBaseState\":\"secondState\","
                + "\"displayName\":\"customDisplay\",\"transitionDescription\":\"trans\",\"transitionName\":\"NAME\","
                + "\"fromSubState\":\"1\",\"toSubState\":\"2\",\"customTransitionConditions\":null,"
                + "\"customTransitionActions\":null}],\"subWorkflowId\":\"subWorkflowId\","
                + "\"connectedSolution\":\"connectedSolutionId\",\"baseWorkflowId\":\"baseWorkflowId\"}";
    }

    public static String subWorkflowBlobWithNoDefaultStartSubState() {
        return "{\"subStates\":["
                + "{\"baseStateName\":\"firstState\",\"subStateName\":\"1\",\"displayName\":\"displayName1\", \"isDefaultStartingSubState\":\"false\", \"startingSubState\":\"true\"},"
                + "{\"baseStateName\":\"firstState\",\"subStateName\":\"2\",\"displayName\":\"displayName2\", \"isDefaultStartingSubState\":\"false\", \"startingSubState\":\"true\"}],"
                + "\"customTransitions\":["
                + "{\"fromBaseState\":\"firstState\",\"toBaseState\":\"secondState\","
                + "\"displayName\":\"customDisplay\",\"transitionDescription\":\"trans\",\"transitionName\":\"NAME\","
                + "\"fromSubState\":\"1\",\"toSubState\":\"2\",\"customTransitionConditions\":null,"
                + "\"customTransitionActions\":null}],\"subWorkflowId\":\"subWorkflowId\","
                + "\"connectedSolution\":\"connectedSolutionId\",\"baseWorkflowId\":\"baseWorkflowId\"}";
    }

    public static String subWorkflowBlob_withConditionSnippets() {
        return "{\"subStates\":["
                + "{\"baseStateName\":\"TestInitialState1\",\"subStateName\":\"originalSub1\",\"displayName\":\"displayName1\"},"
                + "{\"baseStateName\":\"TestSecondState\",\"subStateName\":\"newSub\",\"displayName\":\"displayName2\"},"
                + "{\"baseStateName\":\"TestInitialState2\",\"subStateName\":\"originalSub2\",\"displayName\":\"displayName2\"},"
                + "{\"baseStateName\":\"TestSecondState2\",\"subStateName\":\"newSub2\",\"displayName\":\"displayName2\"}],"
                + "\"customTransitions\":["
                + "{\"fromBaseState\":\"TestInitialState1\",\"toBaseState\":\"TestSecondState\","
                + "\"displayName\":\"customDisplay\",\"transitionDescription\":\"trans\",\"transitionName\":\"NAME\","
                + "\"fromSubState\":\"originalSub1\",\"toSubState\":\"newSub\",\"customTransitionConditions\":[{\"snippit\":\"codeSnippet\", \"arguments\":[]}],\"customTransitionActions\":null},"
                + "{\"fromBaseState\":\"TestInitialState2\",\"toBaseState\":\"TestSecondState2\","
                + "\"displayName\":\"customDisplay\",\"transitionDescription\":\"trans\",\"transitionName\":\"NAME\","
                + "\"fromSubState\":\"originalSub2\",\"toSubState\":\"newSub2\",\"customTransitionConditions\":[{\"snippit\":\"codeSnippet\", \"arguments\":[]}],"
                + "\"customTransitionActions\":null}],\"subWorkflowId\":\"subWorkflowId\","
                + "\"connectedSolution\":\"connectedSolutionId\",\"baseWorkflowId\":\"baseWorkflowId\"}";
    }

    public static String subWorkflowBlob_withFullSnippets() {
        return "{\"subStates\":["
                + "{\"baseStateName\":\"TestInitialState\",\"subStateName\":\"originalSub\",\"displayName\":\"displayName1\"},"
                + "{\"baseStateName\":\"TestSecondState\",\"subStateName\":\"newSub\",\"displayName\":\"displayName2\"},"
                + "{\"baseStateName\":\"TestInitialState2\",\"subStateName\":\"originalSub2\",\"displayName\":\"displayName2\"},"
                + "{\"baseStateName\":\"TestSecondState2\",\"subStateName\":\"newSub2\",\"displayName\":\"displayName2\"}],"
                + "\"customTransitions\":["
                + "{\"fromBaseState\":\"TestInitialState\",\"toBaseState\":\"TestSecondState\","
                + "\"displayName\":\"customDisplay\",\"transitionDescription\":\"trans\",\"transitionName\":\"NAME\","
                + "\"fromSubState\":\"originalSub\",\"toSubState\":\"newSub\",\"customTransitionConditions\":[{\"snippit\":\"codeSnippet\", \"arguments\":[]}],"
                + "\"customTransitionActions\":[{\"snippit\":\"codeSnippet\", \"arguments\":[]}]},"
                + "{\"fromBaseState\":\"TestInitialState2\",\"toBaseState\":\"TestSecondState2\","
                + "\"displayName\":\"customDisplay\",\"transitionDescription\":\"trans\",\"transitionName\":\"NAME\","
                + "\"fromSubState\":\"originalSub2\",\"toSubState\":\"newSub2\",\"customTransitionConditions\":[{\"snippit\":\"codeSnippet\", \"arguments\":[]}],"
                + "\"customTransitionActions\":[{\"snippit\":\"codeSnippet\", \"arguments\":[]}]}],\"subWorkflowId\":\"subWorkflowId\","
                + "\"connectedSolution\":\"connectedSolutionId\",\"baseWorkflowId\":\"baseWorkflowId\"}";
    }

    public static String workflowBlob() {
        return "{\"baseStates\":["
                + "{\"baseStateName\":\"firstState\",\"displayName\":\"displayFirst\"},"
                + "{\"baseStateName\":\"secondState\",\"displayName\":\"displaySecond\"},"
                + "{\"baseStateName\":\"thirdState\",\"displayName\":\"displayThird\"}],"
                + "\"transitions\":["
                + "{\"fromBaseState\":\"Begin\",\"toBaseState\":\"firstState\",\"displayName\":\"FIRST\","
                + "\"transitionDescription\":\"no\",\"transitionName\":\"transitionOne\","
                + "\"messageService\":\"mockEndMessageFlowService\",\"messageTypeFqn\":\"mockEndMessageFlowTypeFqn\"},"
                + "{\"fromBaseState\":\"firstState\",\"toBaseState\":\"secondState\",\"displayName\":\"SECOND\","
                + "\"transitionDescription\":\"plz\",\"transitionName\":\"transitionTwo\","
                + "\"messageService\":\"mockEndMessageFlowService\",\"messageTypeFqn\":\"mockEndMessageFlowTypeFqn\"},"
                + "{\"fromBaseState\":\"secondState\",\"toBaseState\":\"thirdState\",\"displayName\":\"THIRD\","
                + "\"transitionDescription\":\"fruit\",\"transitionName\":\"transitionThree\","
                + "\"messageService\":\"mockEndMessageFlowService\",\"messageTypeFqn\":\"mockEndMessageFlowTypeFqn\"}],"
                + "\"description\":\"Workflow test bonus (this is bonus)\",\"objectTypeId\":\"OBJECT_ID\","
                + "\"applicationId\":\"APP_ID\",\"baseWorkflowId\":\"WORKFLOW_ID\","
                + "\"endMessageFlowService\":\"mockEndMessageFlowService\","
                + "\"endMessageFlowTypeFqn\":\"mockEndMessageFlowTypeFqn\"}";
    }
}
