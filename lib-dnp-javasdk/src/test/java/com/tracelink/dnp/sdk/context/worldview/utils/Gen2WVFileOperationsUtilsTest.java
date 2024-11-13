package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.result.PutTagsResult;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.wv.utils.pipeline.rule.validator.FileStatus;
import com.tracelink.wv.utils.util.json.JsonUtils;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.jupiter.api.Assertions;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingResponse;

import java.util.*;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.ID;
import static com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils.collectFileAttachmentFields;
import static com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils.rollBackTags;
import static com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils.updateTags;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.*;

public class Gen2WVFileOperationsUtilsTest {

    @Mock
    private S3ClientRx s3ClientRx;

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
        rftAttachmentMap.put(objectId, Collections.singletonList(Pair.of("/rftFileAttachment1", attachment)));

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
        assertEquals(jsonObject
                .getJsonObject("rftFileAttachment1")
                .getString("fileStatus"), "ATTACHED");
        assertNotEquals(jsonObject
                .getJsonObject("rftFileAttachment1")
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
        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
                .getString("fileStatus"), "ATTACHED");
        assertNotEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
                .getString("fileStatus"), "UPLOADED");
        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment2")
                .getString("fileStatus"), "ATTACHED");
        assertNotEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment2")
                .getString("fileStatus"), "UPLOADED");

    }


    @Test
    public void test_removeStageTagAndAddObjectIdAsTag_NonUploadedStatus_ThrowsException() throws Exception {
        // Arrange
        String objectId = "test-object-id";

        String userDataStr = ResourceUtils.loadResource("/s3/data/fileAttachmentS3PayloadWithIncorrectStatus.data.json");
        JsonObject jsonObject = JsonObject.fromJson(userDataStr).get();

        //Act & Assert
        IllegalStateException thrown = Assertions.assertThrows(IllegalStateException.class, () ->
                collectFileAttachmentFields(jsonObject, contextLogger)
        );
        modifyObject(jsonObject);
        System.out.println("jsonObject: " + jsonObject);

        //Assert exception message
        Assertions.assertEquals("All attachments must have a status of UPLOADED, ATTACHED, or EMPTY for objectId: " + objectId, thrown.getMessage());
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

    @Test
    public void test_removeStageTagAndAddObjectIdAsTag_MultipleAttachments_NonUploadedStatus_ThrowsException() {
        // Arrange
        String objectId = "test-object-id";
        String userDataStr = ResourceUtils.loadResource("/s3/data/fileAttachmentS3PayloadWithIncorrectStatus.data.json");
        JsonObject jsonObject = JsonObject.fromJson(userDataStr).get();

        // Act & Assert
        IllegalStateException thrown = Assertions.assertThrows(IllegalStateException.class, () ->
                collectFileAttachmentFields(jsonObject, contextLogger)
        );

        Assertions.assertEquals("All attachments must have a status of UPLOADED, ATTACHED, or EMPTY for objectId: " + objectId,
                thrown.getMessage());
    }


    @Test
    public void test_collectFileAttachmentFields_NonExistentInModeledObject() {
        //call collect attachments and check if its working correctly.
        List<String> fileAttachmentPaths = List.of("data/resumeFileAttachment",
                "data/invoicefil2");
        JsonObject jsonObject = getTestModeledObjectWithArray();

//        try {
//            var s = collectFileAttachmentFields(jsonObject, contextLogger);
//        } catch (Exception ex) {
//            fail("Failed while collecting file attachments from payload when the file attachment field does not exist at the path");
//        }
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
        List<PutTagsResult> responses = result.blockingGet();
        assertEquals(1, responses.size());
        verify(contextLogger).error("Gen2WVFileOperationsUtils: Failed to update tags for attachment with key {}: {}", "s3-reference-1", "Tagging failed");
        assertEquals(FileStatus.ERROR, attachment1.getFileStatus());

        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
                .getString("fileStatus"), "ERROR");
        assertNotEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
                .getString("fileStatus"), "UPLOADED");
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
        List<PutTagsResult> responses = result.blockingGet();
        assertEquals(2, responses.size());

        // Verify logging for failure
        verify(contextLogger).error("Gen2WVFileOperationsUtils: Failed to update tags for attachment with key {}: {}", "s3-reference-1", "Tagging failed");

        verify(contextLogger).debug("Gen2WVFileOperationsUtils: Tags updated for attachment with key {}", "s3-reference-2");

        // Verify that the first attachment status was updated to ERROR
        assertEquals(FileStatus.ERROR, attachment1.getFileStatus());

        // Verify that the second attachment's status was updated to ATTACHED
        assertEquals(FileStatus.ATTACHED, attachment2.getFileStatus());

        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
                .getString("fileStatus"), "ERROR");
        assertNotEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
                .getString("fileStatus"), "UPLOADED");
        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment2")
                .getString("fileStatus"), "ATTACHED");
        assertNotEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment2")
                .getString("fileStatus"), "UPLOADED");
    }

    @Test
    public void test_rollbackTags_dontChangeFileStatusForSingleAttachment() {
        String objectId = "test-object-id";
        RftFileAttachment attachment = new RftFileAttachment();
        attachment.setFileStatus(FileStatus.UPLOADED);
        attachment.setS3FileReference("s3-reference-1");
        rftAttachmentMap.put(objectId, Collections.singletonList(Pair.of("/rftFileAttachment1", attachment)));

        var jsonObject = new JsonObject();

        jsonObject.put("data", new JsonObject()
                .put("rftFileAttachment1", new JsonObject()
                        .put("fileStatus", "UPLOADED")
                        .put("s3FileReference", "s3-reference-1")));

        Map<String, String> tags = new HashMap<>();
        tags.put("objectid", objectId);

        // Mock the responses
        when(s3ClientRx.getTags(any(), eq("s3-reference-1"))).thenReturn(Maybe.just(tags));

        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();
        when(s3ClientRx.putTags(any(), eq("s3-reference-1"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));

        rollBackTags(s3ClientRx, Collections.singletonList(Pair.of("/rftFileAttachment1", attachment)), contextLogger)
                .blockingGet();

        verify(contextLogger).debug("Gen2WVFileOperationsUtils: Tags updated for attachment with key {}", attachment.getS3FileReference());
        Assert.assertEquals(attachment.getFileStatus(), FileStatus.UPLOADED);
        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
                .getString("fileStatus"), "UPLOADED");
    }

    @Test
    public void test_rollbackTags_dontChangeFileStatusForMultipleAttachments() {
        // Arrange
        String objectId = "test-object-id";

        RftFileAttachment attachment1 = new RftFileAttachment();
        attachment1.setFileStatus(FileStatus.UPLOADED);
        attachment1.setS3FileReference("s3-reference-1");

        RftFileAttachment attachment2 = new RftFileAttachment();
        attachment2.setFileStatus(FileStatus.UPLOADED);
        attachment2.setS3FileReference("s3-reference-2");

        var jsonObject = new JsonObject();
        jsonObject.put("data", new JsonObject()
                .put("rftFileAttachment1", new JsonObject()
                        .put("fileStatus", "UPLOADED")
                        .put("s3FileReference", "s3-reference-1"))
                .put("rftFileAttachment2", new JsonObject()
                        .put("fileStatus", "UPLOADED")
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
            fail("rollBackTags shouldnt fail if the putTag operation in it fails");
        }


        verify(contextLogger).debug("Gen2WVFileOperationsUtils: Tags updated for attachment with key {}", attachment1.getS3FileReference());
        verify(contextLogger).error("Gen2WVFileOperationsUtils: "
                        + "Failed to update tags for attachment with key {}: {}",
                attachment2.getS3FileReference(), "Tagging failure");

        Assert.assertEquals(attachment1.getFileStatus(), FileStatus.UPLOADED);
        Assert.assertEquals(attachment2.getFileStatus(), FileStatus.UPLOADED);

        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
                .getString("fileStatus"), "UPLOADED");

        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment2")
                .getString("fileStatus"), "UPLOADED");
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
                .thenReturn(Single.just(true));
        when(s3ClientRx.getTags(any(), eq("s3-reference-2")))
                .thenReturn(Maybe.error(new RuntimeException("The specified key does not exist.")));


        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();

        when(s3ClientRx.putTags(any(), eq("s3-reference-2"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));

        RuntimeException thrown = Assertions.assertThrows(RuntimeException.class, () ->
                updateTags(jsonObject, s3ClientRx, Arrays.asList(
                        Pair.of("/data/rftFileAttachment2", attachment2)), contextLogger).blockingGet()
        );

        // Assert exception message
        Assertions.assertEquals("The specified key does not exist.", thrown.getMessage());
    }

    @Test
    public void test_accessDeniedOnPutTags_shouldFailTheSubsequentPutTagsOperation() {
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
            Assertions.assertEquals(AccessDeniedException.class, th.getCause().getClass());
            Assertions.assertEquals("Access Denied", th.getCause().getMessage());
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
        jsonObject
                .put(ID, objectId)
                .put("data", new JsonObject()
                .put("rftFileAttachment1", new JsonObject()
                        .put("fileStatus", "UPLOADED")
                        .put("s3FileReference", "s3-reference-1")));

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
        tagsToBePutTagged.put("objectId", objectId);
        tagsToBePutTagged.put("anotherTag", "someValue");

        when(s3ClientRx.doesObjectExist(any(), any()))
                .thenReturn(Single.just(true));
        updateTags(jsonObject, s3ClientRx,
                Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1)),
                contextLogger).blockingGet();

        verify(contextLogger).debug("Gen2WVFileOperationsUtils: Tags to be persisted: {}", tagsToBePutTagged);


        Assert.assertEquals(attachment1.getFileStatus(), FileStatus.ATTACHED);

        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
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
        tagsToBePutTagged.put("objectId", objectId);
        tagsToBePutTagged.put("anotherTag", "someValue");

        updateTags(jsonObject, s3ClientRx,
                Arrays.asList(Pair.of("/data/rftFileAttachment1", attachment1)),
                contextLogger).blockingGet();

        verify(contextLogger).warn("Gen2WVFileOperationsUtils: Tags fetched for {} were empty or did not contain staged tag",
                attachment1.getS3FileReference());

        verify(contextLogger).debug("Gen2WVFileOperationsUtils: Tags to be persisted: {}",
                tagsToBePutTagged);


        Assert.assertEquals(attachment1.getFileStatus(), FileStatus.ATTACHED);

        assertEquals(jsonObject
                .getJsonObject("data")
                .getJsonObject("rftFileAttachment1")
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


