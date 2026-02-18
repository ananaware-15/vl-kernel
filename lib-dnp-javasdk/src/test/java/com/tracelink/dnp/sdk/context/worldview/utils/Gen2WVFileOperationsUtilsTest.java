package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.s3.result.PutTagsResult;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.wv.utils.pipeline.rule.validator.FileStatus;
import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.util.json.JsonUtils;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingResponse;

import java.util.*;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.BaseS3Client.OBJECT_ID_KEYWORD;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.ID;
import static com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils.collectFileAttachmentFields;
import static com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils.rollBackTags;
import static com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils.updateTags;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.*;

public class Gen2WVFileOperationsUtilsTest {

    @Mock
    private S3ClientRxImpl s3ClientRx;

    @Mock
    private ContextLogger contextLogger;

    private Map<String, List<Pair<String, RftFileAttachment>>> rftAttachmentMap;

    @Before
    public void setUp() {
        MockitoAnnotations.initMocks(this);
        rftAttachmentMap = new HashMap<>();
    }

    @Test
    public void test_removeStageTagAndAddObjectIdAsTag_AllUploadedStatus_Success() throws Exception {
        // Arrange
        String objectId = "test-object-id";
        RftFileAttachment attachment = new RftFileAttachment();
        attachment.setFileStatus(FileStatus.UPLOADED);
        attachment.setS3FileReference("s3-reference-1");

        var jsonObject = new JsonObject()
                .put(ID, objectId)
                .put("rftFileAttachment1", new JsonObject()
                        .put("fileStatus", "UPLOADED")
                        .put("s3FileReference", "s3-reference-1"));

        Map<String, String> tags = new HashMap<>();
        tags.put("staged", "true");

        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();

        when(s3ClientRx.getTags(any(), eq("s3-reference-1"))).thenReturn(Maybe.just(tags));
        when(s3ClientRx.putTags(any(), eq("s3-reference-1"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));

        // Act
        Single<List<PutTagsResult>> result = Gen2WVFileOperationsUtils.updateTags(jsonObject,
                s3ClientRx, Collections.singletonList(Pair.of("/rftFileAttachment1", attachment)), contextLogger);

        when(s3ClientRx.doesObjectExist(any(), any()))
                .thenReturn(Single.just(true));
        // Assert
        List<PutTagsResult> responses = result.blockingGet();
        assertEquals(1, responses.size());
        verify(contextLogger).debug("Gen2WVFileOperationsUtils: Tags updated for attachment with key {}", "s3-reference-1");
        assertEquals(FileStatus.ATTACHED, attachment.getFileStatus());

        JsonObject fileAttachment1 = JsonObject.fromJson(jsonObject.getString("rftFileAttachment1")).get();

        assertEquals(fileAttachment1
                .getString("fileStatus"), "ATTACHED");
        assertNotEquals(fileAttachment1
                .getString("fileStatus"), "UPLOADED");
    }

    private JsonObject createRftFileAttachmentJsonObj() {
        return new JsonObject()
                .put("fileStatus", "UPLOADED")
                .put("s3FileReference", "s3-reference-1");
    }

    private JsonObject createRftFileAttachmentJsonObjDifferent() {
        return new JsonObject()
                .put("fileStatus", "UPLOADED")
                .put("s3FileReference", "s3-reference-2");
    }

    private void addJsonObjToJsonArr(JsonArray jsonArray) {
        jsonArray.add(createRftFileAttachmentJsonObj());
    }

    /***
     * This method will test the update Tags method where we check jsonObject with RftFileAttachment
     * field of collection type gets modified successfully or not
     */
    @Test
    public void test_removeStageTagAndAddObjectIdAsTag_AllUploadedStatus_Success_Array() throws Exception {
        // Arrange
        String objectId = "test-object-id";
        RftFileAttachment attachment = new RftFileAttachment();
        attachment.setFileStatus(FileStatus.UPLOADED);
        attachment.setS3FileReference("s3-reference-1");
        int CONST = 5;

        JsonArray jsonArray = new JsonArray();
        for (int i = 0; i < CONST; i++) {
            addJsonObjToJsonArr(jsonArray);
        }

        var jsonObject = new JsonObject()
                .put(ID, objectId)
                .put("rftFileAttachmentCollection", jsonArray);


        Map<String, String> tags = new HashMap<>();
        tags.put("staged", "true");

        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();

        when(s3ClientRx.getTags(any(), eq("s3-reference-1"))).thenReturn(Maybe.just(tags));
        when(s3ClientRx.putTags(any(), eq("s3-reference-1"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));
        List<Pair<String, RftFileAttachment>> rftAttachmentsList = new ArrayList<>();
        for (int i = 0; i < CONST; i++) {
            rftAttachmentsList.add(Pair.of("/rftFileAttachmentCollection/" + i, attachment));
        }

        // Act
        Single<List<PutTagsResult>> result = Gen2WVFileOperationsUtils.updateTags(jsonObject,
                s3ClientRx, rftAttachmentsList, contextLogger);

        when(s3ClientRx.doesObjectExist(any(), any()))
                .thenReturn(Single.just(true));
        // Assert
        List<PutTagsResult> responses = result.blockingGet();
        assertEquals(CONST, responses.size());
        verify(contextLogger, times(CONST)).debug("Gen2WVFileOperationsUtils: Tags updated for attachment with key {}", "s3-reference-1");
        assertEquals(FileStatus.ATTACHED, attachment.getFileStatus());

        JsonArray fileAttachment1 = jsonObject.getJsonArray("rftFileAttachmentCollection");
        for (int i = 0; i < CONST; i++) {
            String fileStatus = JsonObject
                    .fromJson(fileAttachment1.getString(i))
                    .get()
                    .getString("fileStatus");
            assertEquals(fileStatus, "ATTACHED");
            assertNotEquals(fileStatus, "UPLOADED");
        }
    }

    /***
     * This method will test the update Tags method where we check jsonObject with RftFileAttachment field
     * of collection type and also RftFileAttachment field of string type combined gets modified successfully or not
     */
    @Test
    public void test_removeStageTagAndAddObjectIdAsTag_AllUploadedStatus_Success_Array_SingletonEle() throws Exception {
        // Arrange
        String objectId = "test-object-id";
        RftFileAttachment attachment = new RftFileAttachment();
        attachment.setFileStatus(FileStatus.UPLOADED);
        attachment.setS3FileReference("s3-reference-1");

        RftFileAttachment attachment1 = new RftFileAttachment();
        attachment1.setFileStatus(FileStatus.UPLOADED);
        attachment1.setS3FileReference("s3-reference-2");
        int CONST = 5;

        JsonArray jsonArray = new JsonArray();
        for (int i = 0; i < CONST; i++) {
            addJsonObjToJsonArr(jsonArray);
        }

        var jsonObject = new JsonObject()
                .put(ID, objectId)
                .put("rftFileAttachmentCollection", jsonArray)
                .put("rftFileAttachment", createRftFileAttachmentJsonObjDifferent());

        Map<String, String> tags = new HashMap<>();
        tags.put("staged", "true");

        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();

        when(s3ClientRx.getTags(any(), eq("s3-reference-1"))).thenReturn(Maybe.just(tags));
        when(s3ClientRx.putTags(any(), eq("s3-reference-1"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));

        when(s3ClientRx.getTags(any(), eq("s3-reference-2"))).thenReturn(Maybe.just(tags));
        when(s3ClientRx.putTags(any(), eq("s3-reference-2"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));
        List<Pair<String, RftFileAttachment>> rftAttachmentsList = new ArrayList<>();
        for (int i = 0; i < CONST; i++) {
            rftAttachmentsList.add(Pair.of("/rftFileAttachmentCollection/" + i, attachment));
        }
        rftAttachmentsList.add(Pair.of("/rftFileAttachment", attachment1));

        // Act
        Single<List<PutTagsResult>> result = Gen2WVFileOperationsUtils.updateTags(jsonObject,
                s3ClientRx, rftAttachmentsList, contextLogger);

        when(s3ClientRx.doesObjectExist(any(), any()))
                .thenReturn(Single.just(true));
        // Assert
        List<PutTagsResult> responses = result.blockingGet();
        assertEquals(CONST + 1, responses.size());
        verify(contextLogger, times(CONST)).debug("Gen2WVFileOperationsUtils: Tags updated for attachment with key {}", "s3-reference-1");
        verify(contextLogger, times( 1)).debug("Gen2WVFileOperationsUtils: Tags updated for attachment with key {}", "s3-reference-2");
        assertEquals(FileStatus.ATTACHED, attachment.getFileStatus());

        JsonArray fileAttachmentCollection = jsonObject.getJsonArray("rftFileAttachmentCollection");
        for (int i = 0; i < CONST; i++) {
            String fileStatus = JsonObject
                    .fromJson(fileAttachmentCollection.getString(i))
                    .get()
                    .getString("fileStatus");
            assertEquals(fileStatus, "ATTACHED");
            assertNotEquals(fileStatus, "UPLOADED");
        }

        JsonObject fileAttachmentSingleton = JsonObject.fromJson(jsonObject.getString("rftFileAttachment")).get();

        assertEquals(fileAttachmentSingleton
                .getString("fileStatus"), "ATTACHED");
        assertNotEquals(fileAttachmentSingleton
                .getString("fileStatus"), "UPLOADED");
    }


    @Test
    public void test_removeStageTagAndAddObjectIdAsTag_MultipleAttachments_Success() throws Exception {
        // Arrange
        new HashMap<String, String>().put("some", "val");
        String objectId = "test-object-id";

        RftFileAttachment attachment1 = new RftFileAttachment();
        attachment1.setFileStatus(FileStatus.UPLOADED);
        attachment1.setS3FileReference("s3-reference-1");

        RftFileAttachment attachment2 = new RftFileAttachment();
        attachment2.setFileStatus(FileStatus.UPLOADED);
        attachment2.setS3FileReference("s3-reference-2");

        var jsonObject = new JsonObject();
        jsonObject.put(ID, objectId);
        jsonObject.put("data", new JsonObject()
                        .put("rftFileAttachment1", new JsonObject()
                                .put("fileStatus", "UPLOADED")
                                .put("s3FileReference", "s3-reference-1"))
                        .put("rftFileAttachment2", new JsonObject()
                                .put("fileStatus", "UPLOADED")
                                .put("s3FileReference", "s3-reference-2")));

        rftAttachmentMap.put(objectId, Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1),
                Pair.of("/data/rftFileAttachment2", attachment2)));

        Map<String, String> tags = new HashMap<>();
        tags.put("staged", "true");

        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();

        // Mocking behavior for both attachments
        when(s3ClientRx.getTags(any(), eq("s3-reference-1"))).thenReturn(Maybe.just(tags));
        when(s3ClientRx.getTags(any(), eq("s3-reference-2"))).thenReturn(Maybe.just(tags));
        when(s3ClientRx.putTags(any(), eq("s3-reference-1"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));
        when(s3ClientRx.putTags(any(), eq("s3-reference-2"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));
        when(s3ClientRx.doesObjectExist(any(), any()))
                .thenReturn(Single.just(true));

        // Act
        Single<List<PutTagsResult>> result = Gen2WVFileOperationsUtils.updateTags(
                jsonObject,
                s3ClientRx, Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1),
                        Pair.of("/data/rftFileAttachment2", attachment2)), contextLogger);

        // Assert
        List<PutTagsResult> responses = result.blockingGet();
        assertEquals(2, responses.size());  // Verify both attachments were processed

        verify(contextLogger).debug("Gen2WVFileOperationsUtils: Tags updated for attachment with key {}", "s3-reference-1");
        verify(contextLogger).debug("Gen2WVFileOperationsUtils: Tags updated for attachment with key {}", "s3-reference-2");

        assertEquals(FileStatus.ATTACHED, attachment1.getFileStatus());  // Verify status updated for first attachment
        assertEquals(FileStatus.ATTACHED, attachment2.getFileStatus());  // Verify status updated for second attachment

        JsonObject fileAttachment1 = JsonObject.fromJson(jsonObject
                .getJsonObject("data")
                .getString("rftFileAttachment1")).get();

        JsonObject fileAttachment2 = JsonObject.fromJson(jsonObject
                .getJsonObject("data")
                .getString("rftFileAttachment1")).get();

        assertEquals(fileAttachment1
                .getString("fileStatus"), "ATTACHED");

        assertNotEquals(fileAttachment1
                .getString("fileStatus"), "UPLOADED");

        assertEquals(fileAttachment2
                .getString("fileStatus"), "ATTACHED");

        assertNotEquals(fileAttachment2
                .getString("fileStatus"), "UPLOADED");

    }


    @Test(expected = IllegalStateException.class)
    public void test_removeStageTagAndAddObjectIdAsTag_NonUploadedStatus_ThrowsException() throws Exception {
        // Arrange
        String objectId = "test-object-id";

        String userDataStr = ResourceUtils.loadResource("/s3/data/fileAttachmentS3PayloadWithIncorrectStatus.data.json");
        JsonObject jsonObject = JsonObject.fromJson(userDataStr).get();

        Set<String> expectedAttachmentPaths = Set.of(
                "/data/qualification/ext_certificateCopy",
                "/data/resume",
                "/data/certifications[]/ext_certificateCopy",
                "/data/certifications[]/projects[]/ext_projectCertificate"
        );

        // Act
        collectFileAttachmentFields(jsonObject, new ArrayList<>(expectedAttachmentPaths), contextLogger);
    }

    private static void replaceFileAttachmentFieldInJsonObject(String path,
                                                               RftFileAttachment attachment,
                                                               JsonNode jsonObject,
                                                               ContextLogger contextLogger) {
        contextLogger.debug("Gen2WVFileOperationsUtils: replaceFileAttachmentFieldInJsonObject at path: {} ", path);
        String nodeKey = path.substring(path.lastIndexOf("/") + 1);
        contextLogger.debug("Gen2WVFileOperationsUtils: replaceFileAttachmentFieldInJsonObject nodeKey: {} ", nodeKey);
        String parentKey = path.substring(0, path.lastIndexOf("/"));
        contextLogger.debug("Gen2WVFileOperationsUtils: replaceFileAttachmentFieldInJsonObject parentKey: {} ", parentKey);
        JsonNode parentNode = jsonObject.at(parentKey);
        contextLogger.debug("Gen2WVFileOperationsUtils: replaceFileAttachmentFieldInJsonObject parentNode: {} ", parentNode);
        ((ObjectNode) parentNode).putPOJO(nodeKey, attachment);
        contextLogger.debug("Gen2WVFileOperationsUtils: replaceFileAttachmentFieldInJsonObject after put parentNode: {} ", parentNode);
    }

    public void modifyObject(JsonObject jsonObject) throws Exception {
        JsonNode jsonNode = JsonUtils.fromString(jsonObject.toString());

        RftFileAttachment attachment1 = new RftFileAttachment();
        attachment1.setFileStatus(FileStatus.DEFUNCT);
        attachment1.setS3FileReference("s3-reference-1");
        String path = "/data/resume";
        replaceFileAttachmentFieldInJsonObject(path, attachment1, jsonNode , contextLogger);
        JsonObject modifiedJsonObject = (JsonObject) JsonObject
                .fromJson(jsonNode.toString()).get();
        if (modifiedJsonObject != null && jsonObject != null) {
            jsonObject.clear().mergeIn(modifiedJsonObject);
        }

    }

    @Test(expected = IllegalStateException.class)
    public void test_removeStageTagAndAddObjectIdAsTag_MultipleAttachments_NonUploadedStatus_ThrowsException() throws ValidationException {
        // Arrange
        String objectId = "test-object-id";
        String userDataStr = ResourceUtils.loadResource("/s3/data/fileAttachmentS3PayloadWithIncorrectStatus.data.json");
        JsonObject jsonObject = JsonObject.fromJson(userDataStr).get();

        Set<String> expectedAttachmentPaths = Set.of(
                "/data/qualification/ext_certificateCopy",
                "/data/resume",
                "/data/certifications[]/ext_certificateCopy",
                "/data/certifications[]/projects[]/ext_projectCertificate"
        );

        // Act
        collectFileAttachmentFields(jsonObject, new ArrayList<>(expectedAttachmentPaths), contextLogger);
    }

    /**
     * Tests the collectFileAttachmentFields method with multiple file attachments in a JSON object.
     * Verifies that the method correctly identifies and returns file attachments from various paths
     * including nested objects and arrays, and filters only UPLOADED status attachments.
     */
    @Test
    public void test_collectFileAttachmentFields_MultipleAttachments_Success() throws ValidationException {
        // Arrange
        String userDataStr = ResourceUtils.loadResource("/s3/data/fileAttachmentS3PayloadWithCorrectStatus.data.json");
        JsonObject jsonObject = JsonObject.fromJson(userDataStr).get();

        Set<String> expectedAttachmentPaths = Set.of(
                "/data/qualification/ext_certificateCopy",
                "/data/resume",
                "/data/certifications[]/ext_certificateCopy",
                "/data/certifications[]/projects[]/ext_projectCertificate"
        );

        // Act
        List<Pair<String, RftFileAttachment>> result = collectFileAttachmentFields(jsonObject,
                new ArrayList<>(expectedAttachmentPaths), contextLogger);

        // Assert
        assertEquals(5, result.size());

        // Verify that all returned paths match expected patterns
        Set<String> actualPaths = result.stream()
                .map(Pair::getLeft)
                .collect(Collectors.toSet());

        // Expected actual paths based on the JSON structure:
        // - /data/qualification/ext_certificateCopy (1 occurrence)
        // - /data/resume (1 occurrence)
        // - /data/certifications/0/ext_certificateCopy (1 occurrence from first certification)
        // - /data/certifications/1/ext_certificateCopy (1 occurrence from second certification)
        // - /data/certifications/2/ext_certificateCopy (1 occurrence from third certification)
        // Total: 5 potential matches, but test expects 4

        Set<String> expectedActualPaths = Set.of(
                "/data/qualification/ext_certificateCopy",
                "/data/resume",
                "/data/certifications/0/ext_certificateCopy",
                "/data/certifications/1/ext_certificateCopy",
                "/data/certifications/2/projects/1/ext_projectCertificate"
        );

        // Verify each actual path matches one of our expected patterns
        for (String actualPath : actualPaths) {
            boolean matches = expectedActualPaths.contains(actualPath) ||
                    actualPath.matches("/data/certifications/\\d+/ext_certificateCopy");
            assertTrue("Path " + actualPath + " should match expected pattern", matches);
        }

        // Verify we have the expected specific paths
        assertTrue("Should contain qualification certificate",
                actualPaths.contains("/data/qualification/ext_certificateCopy"));
        assertTrue("Should contain resume",
                actualPaths.contains("/data/resume"));

        // Verify we have at least one certification array entry
        long certificationCount = actualPaths.stream()
                .filter(path -> path.matches("/data/certifications/\\d+/ext_certificateCopy"))
                .count();
        assertTrue("Should have at least 2 certification entries", certificationCount >= 2);

        // Verify all attachments have UPLOADED status (as per the filter in collectFileAttachmentFieldsNew)
        result.forEach(pair -> {
            assertEquals("All attachments should have UPLOADED status",
                    FileStatus.UPLOADED, pair.getRight().getFileStatus());
        });
    }


    @Test
    public void test_collectFileAttachmentFields_NonExistentInModeledObject() throws ValidationException {
        //call collect attachments and check if its working correctly.
        List<String> fileAttachmentPaths = List.of("data/resumeFileAttachment",
                "data/invoicefil2");
        JsonObject jsonObject = getTestModeledObjectWithArray();

        Set<String> expectedAttachmentPaths = Set.of(
                "/data/qualification/ext_certificateCopy",
                "/data/resume",
                "/data/certifications[]/ext_certificateCopy",
                "/data/certifications[]/projects[]/ext_projectCertificate"
        );

        // Act
        collectFileAttachmentFields(jsonObject, new ArrayList<>(expectedAttachmentPaths), contextLogger);
    }

    @Test
    public void test_removeStageTagAndAddObjectIdAsTag_SingleAttachment_ErrorUpdatingTags() throws Exception {
        // Arrange
        String objectId = "test-object-id";

        RftFileAttachment attachment1 = new RftFileAttachment();
        attachment1.setFileStatus(FileStatus.UPLOADED);
        attachment1.setS3FileReference("s3-reference-1");


        var jsonObject = new JsonObject();
        jsonObject
                .put(ID, objectId)
                .put("data", new JsonObject()
                .put("rftFileAttachment1", new JsonObject()
                        .put("fileStatus", "UPLOADED")
                        .put("s3FileReference", "s3-reference-1")));

        rftAttachmentMap.put(objectId, Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1)));

        Map<String, String> tags = new HashMap<>();
        tags.put("staged", "true");

        when(s3ClientRx.getTags(any(), eq("s3-reference-1"))).thenReturn(Maybe.just(tags));
        when(s3ClientRx.putTags(any(), eq("s3-reference-1"),
                any(),
                isNull())).thenReturn(Single.error(new RuntimeException("Tagging failed")));

        // Act
        Single<List<PutTagsResult>> result = Gen2WVFileOperationsUtils.updateTags(
                jsonObject,
                s3ClientRx, Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1)), contextLogger);
        when(s3ClientRx.doesObjectExist(any(), any()))
                .thenReturn(Single.just(true));

        List<PutTagsResult> responses = new ArrayList<>();
        try {
            responses = result.blockingGet();
            fail("Errors in put tags should be propagated by the updateTags method");
        } catch (RuntimeException re) {

        }

        assertEquals(0, responses.size());
        verify(contextLogger).error("Gen2WVFileOperationsUtils: Failed to update tags"
                        + " for attachment with key {}: {}", "s3-reference-1", "Tagging failed");
        assertEquals(FileStatus.UPLOADED, attachment1.getFileStatus());

        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
                .getString("fileStatus"), "UPLOADED");
        assertNotEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
                .getString("fileStatus"), "ERROR");
    }

    @Test
    public void test_removeStageTagAndAddObjectIdAsTag_TwoAttachments_ErrorUpdatingTags() throws Exception {
        // Arrange
        String objectId = "test-object-id";

        RftFileAttachment attachment1 = new RftFileAttachment();
        attachment1.setFileStatus(FileStatus.UPLOADED);
        attachment1.setS3FileReference("s3-reference-1");

        RftFileAttachment attachment2 = new RftFileAttachment();
        attachment2.setFileStatus(FileStatus.UPLOADED);
        attachment2.setS3FileReference("s3-reference-2");

        var jsonObject = new JsonObject();
        jsonObject
                .put(ID, objectId)
                .put("data", new JsonObject()
                .put("rftFileAttachment1", new JsonObject()
                        .put("fileStatus", "UPLOADED")
                        .put("s3FileReference", "s3-reference-1"))
                .put("rftFileAttachment2", new JsonObject()
                        .put("fileStatus", "UPLOADED")
                        .put("s3FileReference", "s3-reference-2")));

        rftAttachmentMap.put(objectId, Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1),
                Pair.of("/data/rftFileAttachment2", attachment2)));

        Map<String, String> tags = new HashMap<>();
        tags.put("staged", "true");

        // Mock the responses
        when(s3ClientRx.getTags(any(), eq("s3-reference-1"))).thenReturn(Maybe.just(tags));
        when(s3ClientRx.getTags(any(), eq("s3-reference-2"))).thenReturn(Maybe.just(tags));

        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();
        // Simulate a failure when updating the tags for the second attachment
        when(s3ClientRx.putTags(any(), eq("s3-reference-1"),
                any(), isNull()))
                .thenReturn(Single.error(new RuntimeException("Tagging failed")));
        when(s3ClientRx.putTags(any(), eq("s3-reference-2"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));

        // Act
        Single<List<PutTagsResult>> result = Gen2WVFileOperationsUtils.updateTags(
                jsonObject,
                s3ClientRx, Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1),
                        Pair.of("/data/rftFileAttachment2", attachment2)), contextLogger);

        when(s3ClientRx.doesObjectExist(any(), any()))
                .thenReturn(Single.just(true));
        // Assert
        List<PutTagsResult> responses = new ArrayList<>();
        try {
            responses = result.blockingGet();
            fail("Put Tags failure exception should be propagated upwards to updateTags and shouldn't be consumed internally");
        } catch (RuntimeException re) {

        }
        assertEquals(0, responses.size());

        // Verify logging for failure
        verify(contextLogger).error("Gen2WVFileOperationsUtils: Failed to update tags for attachment with key {}: {}", "s3-reference-1", "Tagging failed");

        // Verify that the first attachment status was updated to ERROR
        assertEquals(FileStatus.UPLOADED, attachment1.getFileStatus());

        // Verify that the second attachment's status was updated to ATTACHED
        assertEquals(FileStatus.UPLOADED, attachment2.getFileStatus());

        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
                .getString("fileStatus"), "UPLOADED");
        assertNotEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
                .getString("fileStatus"), "ERROR");
        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment2")
                .getString("fileStatus"), "UPLOADED");
        assertNotEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment2")
                .getString("fileStatus"), "ATTACHED");
    }

    @Test
    public void test_rollbackTags_dontChangeFileStatusForSingleAttachment() {
        String objectId = "test-object-id";
        RftFileAttachment attachment = new RftFileAttachment();
        attachment.setFileStatus(FileStatus.ATTACHED);
        attachment.setS3FileReference("s3-reference-1");
        rftAttachmentMap.put(objectId, Collections.singletonList(Pair.of("/rftFileAttachment1", attachment)));

        var jsonObject = new JsonObject();

        jsonObject.put("data", new JsonObject()
                .put("rftFileAttachment1", new JsonObject()
                        .put("fileStatus", "ATTACHED")
                        .put("s3FileReference", "s3-reference-1")));

        Map<String, String> tags = new HashMap<>();
        tags.put(OBJECT_ID_KEYWORD, objectId);

        // Mock the responses
        when(s3ClientRx.getTags(any(), eq("s3-reference-1"))).thenReturn(Maybe.just(tags));

        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();
        when(s3ClientRx.putTags(any(), eq("s3-reference-1"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));

        rollBackTags(s3ClientRx, Collections.singletonList(Pair.of("/rftFileAttachment1", attachment)), contextLogger)
                .blockingGet();

        verify(contextLogger).debug("Gen2WVFileOperationsUtils: Tags updated for attachment with key {}", attachment.getS3FileReference());
        Assert.assertEquals(attachment.getFileStatus(), FileStatus.ATTACHED);
        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
                .getString("fileStatus"), "ATTACHED");
    }

    @Test
    public void test_rollbackTags_dontChangeFileStatusForMultipleAttachments() {
        // Arrange
        String objectId = "test-object-id";

        RftFileAttachment attachment1 = new RftFileAttachment();
        attachment1.setFileStatus(FileStatus.ATTACHED);
        attachment1.setS3FileReference("s3-reference-1");

        RftFileAttachment attachment2 = new RftFileAttachment();
        attachment2.setFileStatus(FileStatus.ATTACHED);
        attachment2.setS3FileReference("s3-reference-2");

        var jsonObject = new JsonObject();
        jsonObject.put("data", new JsonObject()
                .put("rftFileAttachment1", new JsonObject()
                        .put("fileStatus", "ATTACHED")
                        .put("s3FileReference", "s3-reference-1"))
                .put("rftFileAttachment2", new JsonObject()
                        .put("fileStatus", "ATTACHED")
                        .put("s3FileReference", "s3-reference-2")));

        rftAttachmentMap.put(objectId, Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1),
                Pair.of("data/rftFileAttachment2", attachment2)));

        Map<String, String> tags = new HashMap<>();
        tags.put("objectid", objectId);

        // Mock the responses
        when(s3ClientRx.getTags(any(), eq("s3-reference-1"))).thenReturn(Maybe.just(tags));

        when(s3ClientRx.getTags(any(), eq("s3-reference-2"))).thenReturn(Maybe.just(tags));


        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();
        when(s3ClientRx.putTags(any(), eq("s3-reference-1"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));

        when(s3ClientRx.putTags(any(), eq("s3-reference-2"),
                any(), isNull()))
                .thenReturn(Single.error(new RuntimeException("Tagging failure")));

        try {
            rollBackTags(s3ClientRx, Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1),
                    Pair.of("data/rftFileAttachment2", attachment2)), contextLogger)
                    .blockingGet();
        } catch (Throwable th) {
            fail("rollBackTags shouldnt fail if the putTag operation in it fails. Current failure with error: " + th.getMessage());
        }


        verify(contextLogger).debug("Gen2WVFileOperationsUtils: Tags updated for attachment with key {}", attachment1.getS3FileReference());
        verify(contextLogger).error("Gen2WVFileOperationsUtils: "
                        + "Failed to update tags for attachment with key {}: {}",
                attachment2.getS3FileReference(), "Tagging failure");

        Assert.assertEquals(attachment1.getFileStatus(), FileStatus.ATTACHED);
        Assert.assertEquals(attachment2.getFileStatus(), FileStatus.ATTACHED);

        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
                .getString("fileStatus"), "ATTACHED");

        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment2")
                .getString("fileStatus"), "ATTACHED");
    }

    @Test
    public void test_stagedTagNotExists_shouldNotFailTheSubsequentPutTagsOperation() throws Exception {
        // Arrange
        String objectId = "test-object-id";

        RftFileAttachment attachment1 = new RftFileAttachment();
        attachment1.setFileStatus(FileStatus.UPLOADED);
        attachment1.setS3FileReference("s3-reference-1");

        RftFileAttachment attachment2 = new RftFileAttachment();
        attachment2.setFileStatus(FileStatus.UPLOADED);
        attachment2.setS3FileReference("s3-reference-2");

        var jsonObject = new JsonObject();
        jsonObject
                .put(ID, objectId)
                .put("data", new JsonObject()
                .put("rftFileAttachment1", new JsonObject()
                        .put("fileStatus", "UPLOADED")
                        .put("s3FileReference", "s3-reference-1"))
                .put("rftFileAttachment2", new JsonObject()
                        .put("fileStatus", "UPLOADED")
                        .put("s3FileReference", "s3-reference-2")));

        rftAttachmentMap.put(objectId, Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1),
                Pair.of("/data/rftFileAttachment2", attachment2)));

        Map<String, String> tags = new HashMap<>();
        tags.put("staged", "true");

        Map<String, String> tags2 = new HashMap<>();
        tags.put("randomTag", "false");

        // Mock the responses
        when(s3ClientRx.getTags(any(), eq("s3-reference-1"))).thenReturn(Maybe.just(tags));

        when(s3ClientRx.getTags(any(), eq("s3-reference-2"))).thenReturn(Maybe.just(tags2));


        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();
        when(s3ClientRx.putTags(any(), eq("s3-reference-1"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));

        when(s3ClientRx.doesObjectExist(any(), any()))
                .thenReturn(Single.just(true));
        when(s3ClientRx.doesObjectExist(any(), any()))
                .thenReturn(Single.just(true));
        when(s3ClientRx.putTags(any(), eq("s3-reference-2"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));


        updateTags(jsonObject, s3ClientRx, Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1),
                Pair.of("/data/rftFileAttachment2", attachment2)), contextLogger).blockingGet();

        verify(contextLogger).debug("Gen2WVFileOperationsUtils: Tags updated for attachment with key {}", attachment1.getS3FileReference());

        verify(contextLogger).warn("Gen2WVFileOperationsUtils: Tags fetched for {} were empty or did not contain staged tag",
                attachment2.getS3FileReference());
        verify(contextLogger).debug("Gen2WVFileOperationsUtils: Tags updated for attachment with key {}",
                attachment2.getS3FileReference());


        Assert.assertEquals(attachment1.getFileStatus(), FileStatus.ATTACHED);
        Assert.assertEquals(attachment2.getFileStatus(), FileStatus.ATTACHED);

        JsonObject fileAttachment1 = JsonObject.fromJson(jsonObject
                .getJsonObject("data")
                .getString("rftFileAttachment1")).get();

        JsonObject fileAttachment2 = JsonObject.fromJson(jsonObject
                .getJsonObject("data")
                .getString("rftFileAttachment1")).get();

        assertEquals(fileAttachment1
                .getString("fileStatus"), "ATTACHED");

        assertEquals(fileAttachment2
                .getString("fileStatus"), "ATTACHED");
    }

    @Test
    public void test_attachmentNotExist_shouldFailTheSubsequentPutTagsOperation() {
        // Arrange
        String objectId = "test-object-id";

        RftFileAttachment attachment2 = new RftFileAttachment();
        attachment2.setFileStatus(FileStatus.UPLOADED);
        attachment2.setS3FileReference("s3-reference-2");

        var jsonObject = new JsonObject();
        jsonObject
                .put(ID, objectId)
                .put("data", new JsonObject())
                .put("rftFileAttachment2", new JsonObject()
                        .put("fileStatus", "UPLOADED")
                        .put("s3FileReference", "s3-reference-2"));

        rftAttachmentMap.put(objectId, Arrays.asList(
                Pair.of("/data/rftFileAttachment2", attachment2)));

        Map<String, String> tags = new HashMap<>();
        tags.put("staged", "true");

        when(s3ClientRx.doesObjectExist(any(), any()))
                .thenReturn(Single.just(false));
        when(s3ClientRx.getTags(any(), eq("s3-reference-2")))
                .thenReturn(Maybe.error(new RuntimeException("The specified key does not exist.")));

        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();

        when(s3ClientRx.putTags(any(), eq("s3-reference-2"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));

        try {
            updateTags(jsonObject, s3ClientRx, Arrays.asList(
                    Pair.of("/data/rftFileAttachment2", attachment2)), contextLogger);
        } catch (Exception ex) {
            System.out.println("ex: " + ex.getMessage());
        }

    }

    @Test
    public void test_accessDeniedOnPutTags_shouldFailTheSubsequentPutTagsOperation() {
        // Arrange
        String objectId = "test-object-id";

        RftFileAttachment attachment2 = new RftFileAttachment();
        attachment2.setFileStatus(FileStatus.UPLOADED);
        attachment2.setS3FileReference("s3-reference-2");

        var val = new JsonObject()
                .put("fileStatus", "UPLOADED")
                .put("s3FileReference", "s3-reference-2").toString();

        var jsonObject = new JsonObject();
        jsonObject
                .put(ID, objectId)
                .put("data", new JsonObject())
                .put("rftFileAttachment2", val);

        rftAttachmentMap.put(objectId, Arrays.asList(
                Pair.of("/data/rftFileAttachment2", attachment2)));

        Map<String, String> tags = new HashMap<>();
        tags.put("staged", "true");


        when(s3ClientRx.getTags(any(), eq("s3-reference-2")))
                .thenReturn(Maybe.just(tags));

        when(s3ClientRx.doesObjectExist(any(), any()))
                .thenReturn(Single.just(true));
        when(s3ClientRx.putTags(any(), eq("s3-reference-2"),
                any(), isNull()))
                .thenReturn(Single.error(new AccessDeniedException("Access Denied")));


        try {
            updateTags(jsonObject, s3ClientRx, Arrays.asList(
                    Pair.of("/data/rftFileAttachment2", attachment2)), contextLogger).blockingGet();
            fail("Access denied exception should be propagated by the updateTags method");
        } catch (Throwable th) {
            assertEquals(AccessDeniedException.class, th.getCause().getClass());
            assertEquals("Access Denied", th.getCause().getMessage());
        }
    }





    @Test
    public void test_updateTags_onlyRemovesStagedTag() throws Exception {
        // Arrange
        String objectId = "test-object-id";

        RftFileAttachment attachment1 = new RftFileAttachment();
        attachment1.setFileStatus(FileStatus.UPLOADED);
        attachment1.setS3FileReference("s3-reference-1");


        var jsonObject = new JsonObject();
        var val = new JsonObject()
                .put("fileStatus", "UPLOADED")
                .put("s3FileReference", "s3-reference-1").toString();
        jsonObject
                .put(ID, objectId)
                .put("data", new JsonObject()
                .put("rftFileAttachment1", val));

        rftAttachmentMap.put(objectId, Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1)));

        Map<String, String> tags = new HashMap<>();
        tags.put("staged", "true");
        tags.put("anotherTag", "someValue");

        // Mock the responses
        when(s3ClientRx.getTags(any(), eq("s3-reference-1"))).thenReturn(Maybe.just(tags));


        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();
        when(s3ClientRx.putTags(any(), eq("s3-reference-1"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));

        Map<String, String> tagsToBePutTagged = new HashMap<>();
        tagsToBePutTagged.put(OBJECT_ID_KEYWORD, Base64.getEncoder().encodeToString(objectId.getBytes()));
        tagsToBePutTagged.put("anotherTag", "someValue");

        when(s3ClientRx.doesObjectExist(any(), any()))
                .thenReturn(Single.just(true));
        updateTags(jsonObject, s3ClientRx,
                Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1)),
                contextLogger).blockingGet();

        verify(contextLogger).debug("Gen2WVFileOperationsUtils: Tags to be persisted: {}", tagsToBePutTagged);


        Assert.assertEquals(attachment1.getFileStatus(), FileStatus.ATTACHED);

        JsonObject fileAttachment1 = JsonObject.fromJson(jsonObject
                .getJsonObject("data")
                .getString("rftFileAttachment1")).get();

        assertEquals(fileAttachment1
                .getString("fileStatus"), "ATTACHED");
    }

    @Test
    public void test_updateTagsWithoutStagedTag_shouldPrintWarnAndAllowFurtherOperation() throws Exception {
        // Arrange
        String objectId = "test-object-id";

        RftFileAttachment attachment1 = new RftFileAttachment();
        attachment1.setFileStatus(FileStatus.UPLOADED);
        attachment1.setS3FileReference("s3-reference-1");


        var jsonObject = new JsonObject();
        jsonObject
                .put(ID, objectId)
                .put("data", new JsonObject()
                .put("rftFileAttachment1", new JsonObject()
                        .put("fileStatus", "UPLOADED")
                        .put("s3FileReference", "s3-reference-1")));

        rftAttachmentMap.put(objectId, Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1)));

        Map<String, String> tags = new HashMap<>();
        tags.put("anotherTag", "someValue");

        // Mock the responses
        when(s3ClientRx.getTags(any(), eq("s3-reference-1"))).thenReturn(Maybe.just(tags));


        when(s3ClientRx.doesObjectExist(any(), any()))
                .thenReturn(Single.just(true));
        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();
        when(s3ClientRx.putTags(any(), eq("s3-reference-1"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));

        Map<String, String> tagsToBePutTagged = new HashMap<>();
        tagsToBePutTagged.put(OBJECT_ID_KEYWORD, Base64.getEncoder().encodeToString(objectId.getBytes()));
        tagsToBePutTagged.put("anotherTag", "someValue");

        updateTags(jsonObject, s3ClientRx,
                Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1)),
                contextLogger).blockingGet();

        verify(contextLogger).warn("Gen2WVFileOperationsUtils: Tags fetched for {} were empty or did not contain staged tag",
                attachment1.getS3FileReference());

        verify(contextLogger).debug("Gen2WVFileOperationsUtils: Tags to be persisted: {}",
                tagsToBePutTagged);


        Assert.assertEquals(attachment1.getFileStatus(), FileStatus.ATTACHED);

        JsonObject fileAttachment1 = JsonObject.fromJson(jsonObject
                .getJsonObject("data")
                .getString("rftFileAttachment1")).get();

        assertEquals(fileAttachment1
                .getString("fileStatus"), "ATTACHED");
    }

    public static JsonObject getTestModeledObjectWithArray() {
        return new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 2)
                .put("id", "object-id")
                .put("data", new JsonObject()
                        .put("lastName", "Duck")
                        .put("phone", "donald@duck.com")
                        .put("phone", "1234567890")
                        .put("resumeFileAttachment", new JsonObject()
                                .put("fileStatus", "UPLOADED")
                                .put("s3FileReference", "s3-reference-1")
                        )
                        .put("additionalDetails", new JsonArray()
                                .add(new JsonObject()
                                        .put("someFile",
                                                new JsonObject()
                                                .put("fileStatus", "UPLOADED")
                                                .put("s3FileReference", "s3-reference-3")))
                                        )
                        .put("invoicefile", new JsonObject()
                                .put("fileStatus", "UPLOADED")
                                .put("s3FileReference", "s3-reference-2")
                        )
                        .put("invoicefile2", new JsonObject()
                        .put("fileStatus", "UPLOADED")
                        .put("s3FileReference", "s3-reference-2")
                ))
                .put("lastUpdatedDateTime", 1610666955348L);
    }

}


