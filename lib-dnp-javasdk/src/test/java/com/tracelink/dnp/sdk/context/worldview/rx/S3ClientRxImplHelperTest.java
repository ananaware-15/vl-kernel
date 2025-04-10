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

    private final String fileName = "example";
    private final String fileExtension = "txt";
    private final String mimeType = "text/plain";
    private final String s3FileReference = "test/example.txt";
    private final S3TypeEnum s3TypeEnum = S3TypeEnum.STATIC;

    @Before
    public void setUp() {
        MockitoAnnotations.initMocks(this);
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

        TestObserver<String> testObserver = new S3ClientRxImplHelper().buildFileAttachmentJson(
                fileName, fileExtension, mimeType, s3FileReference, s3TypeEnum, mockS3ClientRx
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

        TestObserver<String> testObserver = new S3ClientRxImplHelper().buildFileAttachmentJson(
                fileName, fileExtension, null, s3FileReference, s3TypeEnum, mockS3ClientRx
        ).test();

        testObserver.assertComplete();
        testObserver.assertNoErrors();
        testObserver.assertValue(json -> json.contains("\"mimeType\":\"application/pdf\""));
    }

    /**
     * Tests error case when file is not found in S3 and prints the error message.
     */
    @Test
    public void testBuildFileAttachmentJson_fileNotFound_emitsBadRequestException() {
        when(mockS3ClientRx.headObject(s3TypeEnum, s3FileReference))
                .thenReturn(Maybe.empty());

        TestObserver<String> testObserver = new S3ClientRxImplHelper().buildFileAttachmentJson(
                fileName, fileExtension, mimeType, s3FileReference, s3TypeEnum, mockS3ClientRx
        ).test();

        testObserver.assertError(throwable -> throwable instanceof BadRequestException &&
                throwable.getMessage().contains("File Attachment does not found for:"));

        testObserver.assertNotComplete();
    }
}


