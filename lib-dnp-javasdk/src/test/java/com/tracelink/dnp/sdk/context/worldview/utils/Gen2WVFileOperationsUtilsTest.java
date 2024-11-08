package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.result.PutTagsResult;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.wv.utils.pipeline.rule.validator.FileStatus;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.jupiter.api.Assertions;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingResponse;

import java.util.*;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.ID;
import static com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils.getJsonObjectFromMap;
import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.*;

public class Gen2WVFileOperationsUtilsTest {

    @Mock
    private S3ClientRx s3ClientRx;

    @Mock
    private ContextLogger contextLogger;

    private Map<String, List<RftFileAttachment>> rftAttachmentMap;

    @Before
    public void setUp() {
        MockitoAnnotations.initMocks(this);
        rftAttachmentMap = new HashMap<>();
    }

    @Test
    public void testRemoveStageTagAndAddObjectIdAsTag_AllUploadedStatus_Success() {
        // Arrange
        String objectId = "test-object-id";
        RftFileAttachment attachment = new RftFileAttachment();
        attachment.setFileStatus(FileStatus.UPLOADED);
        attachment.setS3FileReference("s3-reference-1");
        rftAttachmentMap.put(objectId, Collections.singletonList(attachment));

        Map<String, String> tags = new HashMap<>();
        tags.put("staged", "true");

        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();

        when(s3ClientRx.getTags(any(), eq("s3-reference-1"))).thenReturn(Maybe.just(tags));
        when(s3ClientRx.putTags(any(), eq("s3-reference-1"),
                any(), isNull()))
                .thenReturn(Single.just(new PutTagsResult(response.versionId())));

        // Act
        Single<List<PutTagsResult>> result = Gen2WVFileOperationsUtils.updateTags(
                s3ClientRx, rftAttachmentMap, contextLogger);

        // Assert
        List<PutTagsResult> responses = result.blockingGet();
        assertEquals(1, responses.size());
        verify(contextLogger).debug("Tags updated for attachment with key {}", "s3-reference-1");
        assertEquals(FileStatus.ATTACHED, attachment.getFileStatus());
    }

    @Test
    public void testRemoveStageTagAndAddObjectIdAsTag_MultipleAttachments_Success() {
        // Arrange
        String objectId = "test-object-id";

        RftFileAttachment attachment1 = new RftFileAttachment();
        attachment1.setFileStatus(FileStatus.UPLOADED);
        attachment1.setS3FileReference("s3-reference-1");

        RftFileAttachment attachment2 = new RftFileAttachment();
        attachment2.setFileStatus(FileStatus.UPLOADED);
        attachment2.setS3FileReference("s3-reference-2");

        rftAttachmentMap.put(objectId, Arrays.asList(attachment1, attachment2));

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

        // Act
        Single<List<PutTagsResult>> result = Gen2WVFileOperationsUtils.updateTags(
                s3ClientRx, rftAttachmentMap, contextLogger);

        // Assert
        List<PutTagsResult> responses = result.blockingGet();
        assertEquals(2, responses.size());  // Verify both attachments were processed

        verify(contextLogger).debug("Tags updated for attachment with key {}", "s3-reference-1");
        verify(contextLogger).debug("Tags updated for attachment with key {}", "s3-reference-2");

        assertEquals(FileStatus.ATTACHED, attachment1.getFileStatus());  // Verify status updated for first attachment
        assertEquals(FileStatus.ATTACHED, attachment2.getFileStatus());  // Verify status updated for second attachment
    }


    @Test
    public void testRemoveStageTagAndAddObjectIdAsTag_NonUploadedStatus_ThrowsException() {
        // Arrange
        String objectId = "test-object-id";
        RftFileAttachment attachment = new RftFileAttachment();
        attachment.setFileStatus(FileStatus.UPLOADING);  // Non-uploaded status
        rftAttachmentMap.put(objectId, Collections.singletonList(attachment));

        // Act & Assert
        IllegalStateException thrown = Assertions.assertThrows(IllegalStateException.class, () ->
                Gen2WVFileOperationsUtils.updateTags(s3ClientRx, rftAttachmentMap, contextLogger).blockingGet()
        );

        // Assert exception message
        Assertions.assertEquals("All attachments must have a status of UPLOADED, ATTACHED, or EMPTY for objectId: " + objectId, thrown.getMessage());
    }

    @Test
    public void testRemoveStageTagAndAddObjectIdAsTag_MultipleAttachments_NonUploadedStatus_ThrowsException() {
        // Arrange
        String objectId = "test-object-id";
        RftFileAttachment attachment1 = new RftFileAttachment();
        attachment1.setFileStatus(FileStatus.UPLOADING);  // Non-uploaded status

        RftFileAttachment attachment2 = new RftFileAttachment();
        attachment2.setFileStatus(FileStatus.UPLOADED);  // Uploaded status

        rftAttachmentMap.put(objectId, Arrays.asList(attachment1, attachment2));

        // Act & Assert
        IllegalStateException thrown = Assertions.assertThrows(IllegalStateException.class, () ->
                Gen2WVFileOperationsUtils.updateTags(s3ClientRx, rftAttachmentMap, contextLogger).blockingGet()
        );

        // Assert exception message for the first non-uploaded attachment
        Assertions.assertEquals("All attachments must have a status of UPLOADED, ATTACHED, or EMPTY for objectId: " + objectId, thrown.getMessage());
    }


    @Test
    public void testRemoveStageTagAndAddObjectIdAsTag_SingleAttachment_ErrorUpdatingTags() {
        // Arrange
        String objectId = "test-object-id";
        RftFileAttachment attachment = new RftFileAttachment();
        attachment.setFileStatus(FileStatus.UPLOADED);
        attachment.setS3FileReference("s3-reference-1");
        rftAttachmentMap.put(objectId, Collections.singletonList(attachment));

        Map<String, String> tags = new HashMap<>();
        tags.put("staged", "true");

        when(s3ClientRx.getTags(any(), eq("s3-reference-1"))).thenReturn(Maybe.just(tags));
        when(s3ClientRx.putTags(any(), eq("s3-reference-1"),
                any(),
                isNull())).thenReturn(Single.error(new RuntimeException("Tagging failed")));

        // Act
        Single<List<PutTagsResult>> result = Gen2WVFileOperationsUtils.updateTags(
                s3ClientRx, rftAttachmentMap, contextLogger);

        List<PutTagsResult> responses = result.blockingGet();
        assertEquals(1, responses.size());
        verify(contextLogger).error("Failed to update tags for attachment with key {}: {}", "s3-reference-1", "Tagging failed");
        assertEquals(FileStatus.ERROR, attachment.getFileStatus());
    }

    @Test
    public void testRemoveStageTagAndAddObjectIdAsTag_TwoAttachments_ErrorUpdatingTags() {
        // Arrange
        String objectId = "test-object-id";
        RftFileAttachment attachment1 = new RftFileAttachment();
        attachment1.setFileStatus(FileStatus.UPLOADED);
        attachment1.setS3FileReference("s3-reference-1");

        RftFileAttachment attachment2 = new RftFileAttachment();
        attachment2.setFileStatus(FileStatus.UPLOADED);
        attachment2.setS3FileReference("s3-reference-2");

        rftAttachmentMap.put(objectId, Arrays.asList(attachment1, attachment2));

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
                s3ClientRx, rftAttachmentMap, contextLogger);

        // Assert
        List<PutTagsResult> responses = result.blockingGet();
        assertEquals(2, responses.size());

        // Verify logging for failure
        verify(contextLogger).error("Failed to update tags for attachment with key {}: {}", "s3-reference-1", "Tagging failed");

        verify(contextLogger).debug("Tags updated for attachment with key {}", "s3-reference-2");

        // Verify that the first attachment status was updated to EMPTY
        assertEquals(FileStatus.ERROR, attachment1.getFileStatus());

        // Verify that the second attachment's status was updated to ATTACHED
        assertEquals(FileStatus.ATTACHED, attachment2.getFileStatus());
    }

}


