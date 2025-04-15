package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;

import static org.mockito.Mockito.*;

/**
 * Unit tests for S3ClientRxImplHelper.
 */
public class S3ClientRxImplHelperTest {

    @Mock
    private S3ClientRxImpl mockS3ClientRx;

    private String fileName;
    private final String fileExtension = "txt";
    private final String mimeType = "text/plain";
    private final String s3FileReference = "test/example.txt";
    private final S3TypeEnum s3TypeEnum = S3TypeEnum.STATIC;

    @Before
    public void setUp() {
        MockitoAnnotations.initMocks(this);
        fileName = "example";
    }

    /**
     * Tests successful JSON creation with valid headObject response.
     */
    @Test
    public void testBuildFileAttachmentJson_success() {
        HeadObjectResponse headResponse = HeadObjectResponse.builder()
                .contentLength(1234L)
                .contentType("application/pdf")
                .build();

        when(mockS3ClientRx.headObject(s3TypeEnum, s3FileReference))
                .thenReturn(Maybe.just(headResponse));

        TestObserver<String> testObserver = new S3ClientRxImplHelper(mockS3ClientRx).buildFileAttachmentJson(
                fileName, fileExtension, mimeType, s3FileReference, s3TypeEnum
        ).test();

        testObserver.assertComplete();
        testObserver.assertNoErrors();
        testObserver.assertValue(json ->
                json.contains("\"fileName\":\"example\"") &&
                        json.contains("\"fileExtension\":\"txt\"") &&
                        json.contains("\"mimeType\":\"text/plain\"") &&
                        json.contains("\"fileSize\":1234") &&
                        json.contains("\"fileStatus\":\"UPLOADED\"")
        );
    }

    /**
     * Tests fallback to content type from S3 when MIME type is null.
     */
    @Test
    public void testBuildFileAttachmentJson_mimeTypeNull_usesS3ContentType() {
        HeadObjectResponse headResponse = HeadObjectResponse.builder()
                .contentLength(2048L)
                .contentType("application/pdf")
                .build();

        when(mockS3ClientRx.headObject(s3TypeEnum, s3FileReference))
                .thenReturn(Maybe.just(headResponse));

        TestObserver<String> testObserver = new S3ClientRxImplHelper(mockS3ClientRx).buildFileAttachmentJson(
                fileName, fileExtension, null, s3FileReference, s3TypeEnum
        ).test();

        testObserver.assertComplete();
        testObserver.assertNoErrors();
        testObserver.assertValue(json -> json.contains("\"mimeType\":\"application/pdf\""));
    }

    /**
     * Tests fallback to extract the file extension from file Name (everything after the last period in the FileName.)
     * when file extension is null.
     */
    @Test
    public void testBuildFileAttachmentJson_fileExtensionNull_positive() {
        fileName = "example.txt";
        HeadObjectResponse headResponse = HeadObjectResponse.builder()
                .contentLength(2048L)
                .contentType("application/pdf")
                .build();

        when(mockS3ClientRx.headObject(s3TypeEnum, s3FileReference))
                .thenReturn(Maybe.just(headResponse));

        TestObserver<String> testObserver = new S3ClientRxImplHelper(mockS3ClientRx).buildFileAttachmentJson(
                fileName, null, null, s3FileReference, s3TypeEnum
        ).test();

        testObserver.assertComplete();
        testObserver.assertNoErrors();
        testObserver.assertValue(json -> json.contains("\"fileExtension\":\"txt\""));
    }

    /**
     * Tests fallback to set file extension as empty string If there is no period in the FileName
     * when file extension is null.
     */
    @Test
    public void testBuildFileAttachmentJson_fileExtensionNull_negative() {
        HeadObjectResponse headResponse = HeadObjectResponse.builder()
                .contentLength(2048L)
                .contentType("application/pdf")
                .build();

        when(mockS3ClientRx.headObject(s3TypeEnum, s3FileReference))
                .thenReturn(Maybe.just(headResponse));

        TestObserver<String> testObserver = new S3ClientRxImplHelper(mockS3ClientRx).buildFileAttachmentJson(
                fileName, null, null, s3FileReference, s3TypeEnum
        ).test();

        testObserver.assertComplete();
        testObserver.assertNoErrors();
        testObserver.assertValue(json -> json.contains("\"fileExtension\":\"\""));
    }

    /**
     * Tests fallback to set file extension as empty string If FileName is null
     * when file extension is null.
     */
    @Test
    public void testBuildFileAttachmentJson_fileExtensionNull_fileNameNull() {
        HeadObjectResponse headResponse = HeadObjectResponse.builder()
                .contentLength(2048L)
                .contentType("application/pdf")
                .build();

        when(mockS3ClientRx.headObject(s3TypeEnum, s3FileReference))
                .thenReturn(Maybe.just(headResponse));

        TestObserver<String> testObserver = new S3ClientRxImplHelper(mockS3ClientRx).buildFileAttachmentJson(
                null, null, null, s3FileReference, s3TypeEnum
        ).test();

        testObserver.assertComplete();
        testObserver.assertNoErrors();
        testObserver.assertValue(json -> json.contains("\"fileExtension\":\"\""));
    }

    /**
     * Tests error case when file is not found in S3.
     */
    @Test
    public void testBuildFileAttachmentJson_fileNotFound_emitsBadRequestException() {
        when(mockS3ClientRx.headObject(s3TypeEnum, s3FileReference))
                .thenReturn(Maybe.empty());

        TestObserver<String> testObserver = new S3ClientRxImplHelper(mockS3ClientRx).buildFileAttachmentJson(
                fileName, fileExtension, mimeType, s3FileReference, s3TypeEnum
        ).test();

        testObserver.assertError(throwable -> throwable instanceof BadRequestException &&
                throwable.getMessage().contains("File Attachment not found for:"));

        testObserver.assertNotComplete();
    }
}


