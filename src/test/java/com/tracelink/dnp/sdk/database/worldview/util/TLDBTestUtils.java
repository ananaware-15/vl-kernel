package com.tracelink.dnp.sdk.database.worldview.util;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.query.Filters;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.pojos.workflowmanager.readworkflowversionresponsev1.Transition;
import com.tracelink.dnp.pojos.workflowmanager.readworkflowversionresponsev1.WorkflowManagerReadWorkflowVersionResponseV1;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.database.worldview.WorldviewDatabaseImpl;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.client.result.ReadResultEntry;
import com.tracelink.wv.client.result.WriteResultEntry;
import com.tracelink.wv.common.model.misc.Metadata;
import com.tracelink.wv.common.util.Guid;
import org.mockito.ArgumentMatchers;
import org.powermock.api.mockito.PowerMockito;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;

import io.reactivex.Single;

import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.randomKey;
import static org.junit.Assert.assertTrue;

/**
 * Utils class for TLDB related unit tests
 */
public class TLDBTestUtils {

    public static final String DNP_USER = ResourceUtils.loadResource("/data/tldb/dnp-user.json");
    public static final String DNP_USER_SCHEMA_ID = "wv:dnp-user-schema:v1.json";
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
        TLDBClientRxImpl client = PowerMockito.mock(TLDBClientRxImpl.class);
        PowerMockito.when(client.initDbInstance(ArgumentMatchers.any(ContextLogger.class))).thenReturn(client);
        TLDBClientRxImpl.Builder builder = PowerMockito.spy(TLDBClientRxImpl.builder());
        PowerMockito.when(builder.build()).thenReturn(client);
        PowerMockito.mockStatic(TLDBClientRxImpl.class);
        PowerMockito.when(TLDBClientRxImpl.builder()).thenReturn(builder);
    }

    public static void mockWorldviewClientInit() {
        WorldviewDatabaseImpl client = PowerMockito.mock(WorldviewDatabaseImpl.class);
        PowerMockito.when(client.initDbInstance(ArgumentMatchers.any(ContextLogger.class))).thenReturn(client);
        WorldviewDatabaseImpl.Builder builder = PowerMockito.spy(WorldviewDatabaseImpl.builder());
        PowerMockito.when(builder.build()).thenReturn(client);
        PowerMockito.mockStatic(WorldviewDatabaseImpl.class);
        PowerMockito.when(WorldviewDatabaseImpl.builder()).thenReturn(builder);
    }

    public static Single<com.tracelink.wv.client.result.WriteResult> getPositiveDbSaveForNegativeTest() {
        return Single.just(
                com.tracelink.wv.client.result.WriteResult.builder().withEntry(WriteResultEntry.builder()
                        .withPrimaryKey(Guid.type1())
                        .withPayload(Guid.type1())
                        .withMetadata(Metadata.builder().setDbTxId(1).setDataVersion(1).build())
                        .build()).build());
    }

    //TODO remove once the state variables for objects are not inside a data object anymore
    public static String getRegularJson() {
        return "{\n"
                + "\t\"id\": \"123\",\n"
                + "    \"data\": {\n"
                + "    \t\"stuff\": \"" + randomKey() + "\"\n"
                + "    }\n"
                + "}";
    }

    public static String jsonWithState(String baseState, String subState) {
        return "{\n"
                + "\t\"id\": \"123\",\n"
                + "\t\"objectType\": \"workflow:object:v1\",\n"
                + "    \"data\": {\n"
                + "    \t\"testBaseState\": \"" + baseState + "\",\n"
                + "    \t\"testSubState\": \"" + subState + "\"\n"
                + "    }\n"
                + "}";
    }


    public static WorkflowManagerReadWorkflowVersionResponseV1 getWorkflowVersionResponse() {
        WorkflowManagerReadWorkflowVersionResponseV1 response = new WorkflowManagerReadWorkflowVersionResponseV1();
        response.getData()
                .withBaseStates(Lists.newArrayList("Begin", "TestInitialState", "TestSecondState"))
                .withTransitions(Lists.newArrayList(
                        new Transition()
                                .withTransitionName("BeginTransition")
                                .withFromState("Begin")
                                .withToState("TestInitialState"),
                        new Transition()
                                .withTransitionName("FirstTransition")
                                .withFromState("TestInitialState")
                                .withToState("TestSecondState")
                ));
        return response;
    }
}
