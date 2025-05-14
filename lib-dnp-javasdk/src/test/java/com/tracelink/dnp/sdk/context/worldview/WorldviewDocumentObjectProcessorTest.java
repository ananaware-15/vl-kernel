package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.sdk.context.worldview.tika.TikaProcessingException;
import com.tracelink.dnp.sdk.context.worldview.tika.TikaProcessingResult;
import com.tracelink.dnp.sdk.context.worldview.tika.TikaProcessor;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import org.elasticsearch.action.bulk.BulkResponse;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import static org.mockito.Mockito.*;

/**
 * Unit tests for {@link WorldviewDocumentObjectProcessor}.
 */
@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({TikaProcessor.class})
public class WorldviewDocumentObjectProcessorTest {

    @Mock
    private DnpContextRx dnpContextRx;
    @Mock
    private ContextLogger contextLogger;
    @Mock
    private WorldviewClientRx worldview;
    @Mock
    private S3ClientRx s3;
    @Mock
    private ElasticsearchClientRx elasticsearch;
    @Mock
    private TikaProcessingResult tikaProcessingResultMock;
    @Mock
    private TikaProcessor tikaProcessorMock;

    private final S3TypeEnum fileAttachmentBucketType = S3TypeEnum.STATIC;

    private WorldviewDocumentObjectProcessor processor;

    /**
     * Initializes mocks and sets up the {@link WorldviewDocumentObjectProcessor} instance before each test.
     */
    @Before
    public void setUp() {
        MockitoAnnotations.initMocks(this);
        when(dnpContextRx.worldview()).thenReturn(worldview);
        when(dnpContextRx.log()).thenReturn(contextLogger);
        when(worldview.s3()).thenReturn(s3);
        when(worldview.elasticsearch()).thenReturn(elasticsearch);
        processor = new WorldviewDocumentObjectProcessor(dnpContextRx);

        PowerMockito.mockStatic(TikaProcessor.class);
        PowerMockito.when(TikaProcessor.getInstance()).thenReturn(tikaProcessorMock);
        Mockito.when(tikaProcessorMock.process(any(byte[].class)))
                .thenReturn(Single.just(tikaProcessingResultMock));
        Mockito.when(tikaProcessingResultMock.getContent()).thenReturn("dummy-search-terms");
    }

    /**
     * Tests successful execution of {@code processDocument}, ensuring all dependencies return expected results.
     */
    @Test
    public void testProcess_Success() {
        S3TypeEnum s3Type = S3TypeEnum.DYNAMIC;
        String docKey = "/folder1/folder2/doc1";
        String extractedTermsDocKey = docKey + ".terms";
        String objKey = "/folder1/folder2/obj1";
        String docContent = "raw-document-content";
        String searchTerms = "dummy-search-terms";

        // load a user object from a local json file
        String dnpCityDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpCityDocType.data.json");
        JsonObject dnpCityData = JsonObject.fromJson(dnpCityDataStr).get();

        BulkResponse bulkResponse = mock(BulkResponse.class);
        PutObjectResponse putObjectResponse = PutObjectResponse.builder().build();

        when(s3.getUnmodeledObjectAsBytes(fileAttachmentBucketType, extractedTermsDocKey)).thenReturn(Maybe.empty());
        when(s3.getUnmodeledObjectAsBytes(fileAttachmentBucketType, docKey)).thenReturn(Maybe.just(docContent.getBytes()));
        when(s3.putUnmodeledObjectAsBytes(eq(fileAttachmentBucketType), any(), eq(searchTerms.getBytes()))).thenReturn(Single.just(putObjectResponse));
        when(s3.getModeledObject(s3Type, objKey)).thenReturn(Maybe.just(dnpCityData));
        when(s3.updateModeledObject(any(), any(), any(), any())).thenReturn(Single.just(putObjectResponse));
        when(s3.updateModeledObject(any(), any(), any())).thenReturn(Single.just(putObjectResponse));
        when(elasticsearch.index(eq(ESIndexTypeEnum.MUTABLE), anyList())).thenReturn(Single.just(bulkResponse));

        TestObserver<Void> testObserver = processor.process(s3Type, docKey, objKey, "eTag").test();
        testObserver.awaitTerminalEvent();
        testObserver.assertComplete();

        // Verifications
        verify(s3, times(1)).getUnmodeledObjectAsBytes(fileAttachmentBucketType, extractedTermsDocKey);
        verify(s3, times(1)).getUnmodeledObjectAsBytes(fileAttachmentBucketType, docKey);
        verify(s3, times(1)).putUnmodeledObjectAsBytes(eq(fileAttachmentBucketType), any(), eq(searchTerms.getBytes()));
        verify(s3, times(1)).getModeledObject(s3Type, objKey);
        verify(s3, times(1)).updateModeledObject(any(), any(), any(), any());
        verify(elasticsearch, times(1)).index(eq(ESIndexTypeEnum.MUTABLE), anyList());
    }


    /**
     * Tests successful execution of {@code processDocument} when extracted-search-terms file is exist on
     * expected s3 location  , ensuring all dependencies return expected results.
     */
    @Test
    public void testProcess_Success_extractedTermsExists() {
        S3TypeEnum s3Type = S3TypeEnum.DYNAMIC;
        String docKey = "/folder1/folder2/doc1";
        String extractedTermsDocKey = docKey + ".terms";
        String objKey = "/folder1/folder2/obj1";
        String docContent = "raw-document-content";
        String searchTerms = "dummy-search-terms";

        // load a user object from a local json file
        String dnpCityDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpCityDocType.data.json");
        JsonObject dnpCityData = JsonObject.fromJson(dnpCityDataStr).get();

        BulkResponse bulkResponse = mock(BulkResponse.class);
        PutObjectResponse putObjectResponse = PutObjectResponse.builder().build();

        when(s3.getUnmodeledObjectAsBytes(fileAttachmentBucketType, extractedTermsDocKey)).thenReturn(Maybe.just(docContent.getBytes()));
        when(s3.getUnmodeledObjectAsBytes(fileAttachmentBucketType, docKey)).thenReturn(Maybe.just(docContent.getBytes()));
        when(s3.putUnmodeledObjectAsBytes(eq(fileAttachmentBucketType), any(), eq(searchTerms.getBytes()))).thenReturn(Single.just(putObjectResponse));
        when(s3.getModeledObject(s3Type, objKey)).thenReturn(Maybe.just(dnpCityData));
        when(s3.updateModeledObject(any(), any(), any(), any())).thenReturn(Single.just(putObjectResponse));
        when(s3.updateModeledObject(any(), any(), any())).thenReturn(Single.just(putObjectResponse));
        when(elasticsearch.index(eq(ESIndexTypeEnum.MUTABLE), anyList())).thenReturn(Single.just(bulkResponse));

        TestObserver<Void> testObserver = processor.process(s3Type, docKey, objKey, "eTag").test();
        testObserver.awaitTerminalEvent();
        testObserver.assertComplete();

        // Verifications
        verify(s3, times(1)).getUnmodeledObjectAsBytes(fileAttachmentBucketType, extractedTermsDocKey);
        verify(s3, times(0)).getUnmodeledObjectAsBytes(fileAttachmentBucketType, docKey);
        verify(s3, times(0)).putUnmodeledObjectAsBytes(eq(fileAttachmentBucketType), any(), eq(searchTerms.getBytes()));
        verify(s3, times(1)).getModeledObject(s3Type, objKey);
        verify(s3, times(1)).updateModeledObject(any(), any(), any(), any());
        verify(elasticsearch, times(1)).index(eq(ESIndexTypeEnum.MUTABLE), anyList());
    }

    /**
     * Tests behavior when there is an error while processing through Tika
     * Ensures that the process continues gracefully without attempting unnecessary operations.
     */
    @Test
    public void testProcess_TikaProcessingException() {
        S3TypeEnum s3Type = S3TypeEnum.DYNAMIC;
        String docKey = "/folder1/folder2/doc1";
        String extractedTermsDocKey = docKey + ".terms";
        String objKey = "/folder1/folder2/obj1";
        String searchTerms = "dummy-search-terms";
        String docContent = "raw-document-content";

        String dnpCityDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpCityDocType.data.json");
        JsonObject dnpCityData = JsonObject.fromJson(dnpCityDataStr).get();

        BulkResponse bulkResponse = mock(BulkResponse.class);
        PutObjectResponse putObjectResponse = PutObjectResponse.builder().build();

        when(s3.getUnmodeledObjectAsBytes(fileAttachmentBucketType, extractedTermsDocKey)).thenReturn(Maybe.empty());
        when(s3.getUnmodeledObjectAsBytes(fileAttachmentBucketType, docKey)).thenReturn(Maybe.just(docContent.getBytes()));  // missing document
        when(s3.putUnmodeledObjectAsBytes(eq(fileAttachmentBucketType), any(), eq(searchTerms.getBytes()))).thenReturn(Single.just(putObjectResponse));
        when(elasticsearch.index(eq(ESIndexTypeEnum.MUTABLE), anyList())).thenReturn(Single.just(bulkResponse));
        when(s3.getModeledObject(s3Type, objKey)).thenReturn(Maybe.just(dnpCityData));
        when(s3.updateModeledObject(any(), any(), any(), any())).thenReturn(Single.just(putObjectResponse));
        when(s3.updateModeledObject(any(), any(), any())).thenReturn(Single.just(putObjectResponse));
        when(elasticsearch.index(eq(ESIndexTypeEnum.MUTABLE), anyList())).thenReturn(Single.just(bulkResponse));

        // Return Single.error() instead of throwing an exception
        Mockito.when(tikaProcessorMock.process(any(byte[].class)))
                .thenReturn(Single.error(new TikaProcessingException("TikaProcessingException")));

        TestObserver<Void> testObserver = processor.process(s3Type, docKey, objKey, "eTag").test();
        testObserver.awaitTerminalEvent();
        testObserver.assertComplete(); // Process should continue gracefully

        // Verifications
        verify(s3, times(1)).getUnmodeledObjectAsBytes(fileAttachmentBucketType, extractedTermsDocKey);
        verify(s3, times(1)).getUnmodeledObjectAsBytes(fileAttachmentBucketType, docKey);
        verify(s3, never()).putUnmodeledObjectAsBytes(eq(fileAttachmentBucketType), any(), eq(searchTerms.getBytes()));
        verify(s3, never()).updateModeledObject(any(), any(), any(), any());

        // Error handling flow verifications
        verify(s3, times(1)).getModeledObject(s3Type, objKey);
        verify(s3, times(1)).updateModeledObject(any(), any(), any());
        verify(elasticsearch, times(1)).index(eq(ESIndexTypeEnum.MUTABLE), anyList());
    }

    /**
     * Tests behavior when the document to be processed is not found in S3.
     * Ensures that the process continues gracefully without attempting unnecessary operations.
     */
    @Test
    public void testProcess_DocumentNotFound() {
        S3TypeEnum s3Type = S3TypeEnum.DYNAMIC;
        String docKey = "/folder1/folder2/doc1";
        String extractedTermsDocKey = docKey + ".terms";
        String objKey = "/folder1/folder2/obj1";
        String searchTerms = "dummy-search-terms";
        String docContent = "raw-document-content";

        String dnpCityDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpCityDocType.data.json");
        JsonObject dnpCityData = JsonObject.fromJson(dnpCityDataStr).get();

        BulkResponse bulkResponse = mock(BulkResponse.class);
        PutObjectResponse putObjectResponse = PutObjectResponse.builder().build();

        when(s3.getUnmodeledObjectAsBytes(fileAttachmentBucketType, extractedTermsDocKey)).thenReturn(Maybe.empty());
        when(s3.getUnmodeledObjectAsBytes(fileAttachmentBucketType, docKey)).thenReturn(Maybe.empty());  // missing document
        when(s3.putUnmodeledObjectAsBytes(eq(fileAttachmentBucketType), any(), eq(searchTerms.getBytes()))).thenReturn(Single.just(putObjectResponse));
        when(elasticsearch.index(eq(ESIndexTypeEnum.MUTABLE), anyList())).thenReturn(Single.just(bulkResponse));
        when(s3.getModeledObject(s3Type, objKey)).thenReturn(Maybe.just(dnpCityData));
        when(s3.updateModeledObject(any(), any(), any(), any())).thenReturn(Single.just(putObjectResponse));
        when(s3.updateModeledObject(any(), any(), any())).thenReturn(Single.just(putObjectResponse));
        when(elasticsearch.index(eq(ESIndexTypeEnum.MUTABLE), anyList())).thenReturn(Single.just(bulkResponse));

        TestObserver<Void> testObserver = processor.process(s3Type, docKey, objKey, "eTag").test();
        testObserver.awaitTerminalEvent();
        testObserver.assertComplete(); // Process should continue gracefully

        // Verifications
        verify(s3, times(1)).getUnmodeledObjectAsBytes(fileAttachmentBucketType, extractedTermsDocKey);
        verify(s3, times(1)).getUnmodeledObjectAsBytes(fileAttachmentBucketType, docKey);
        verify(s3, never()).putUnmodeledObjectAsBytes(eq(fileAttachmentBucketType), any(), eq(searchTerms.getBytes()));
        verify(s3, never()).updateModeledObject(any(), any(), any(), any());

        // Error handling flow verifications
        verify(s3, times(1)).getModeledObject(s3Type, objKey);
        verify(s3, times(1)).updateModeledObject(any(), any(), any());
        verify(elasticsearch, times(1)).index(eq(ESIndexTypeEnum.MUTABLE), anyList());
    }

    /**
     * Tests scenario where storing search terms in S3 fails.
     * Verifies that the process continues without indexing in OpenSearch.
     */
    @Test
    public void testProcess_SearchTermStorageFails() {
        S3TypeEnum s3Type = S3TypeEnum.DYNAMIC;
        String docKey = "/folder1/folder2/doc1";
        String extractedTermsDocKey = docKey + ".terms";
        String objKey = "/folder1/folder2/obj1";
        String docContent = "raw-document-content";
        String searchTerms = "dummy-search-terms";

        String dnpCityDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpCityDocType.data.json");
        JsonObject dnpCityData = JsonObject.fromJson(dnpCityDataStr).get();

        BulkResponse bulkResponse = mock(BulkResponse.class);
        PutObjectResponse putObjectResponse = PutObjectResponse.builder().build();

        when(s3.getUnmodeledObjectAsBytes(fileAttachmentBucketType, extractedTermsDocKey)).thenReturn(Maybe.empty());
        when(s3.getUnmodeledObjectAsBytes(fileAttachmentBucketType, docKey)).thenReturn(Maybe.just(docContent.getBytes()));
        when(s3.putUnmodeledObjectAsBytes(eq(fileAttachmentBucketType), any(), eq(searchTerms.getBytes())))
                .thenReturn(Single.error(new RuntimeException("S3 store failed"))); // failure
        when(elasticsearch.index(eq(ESIndexTypeEnum.MUTABLE), anyList())).thenReturn(Single.just(bulkResponse));
        when(s3.getModeledObject(s3Type, objKey)).thenReturn(Maybe.just(dnpCityData));
        when(s3.updateModeledObject(any(), any(), any(), any())).thenReturn(Single.just(putObjectResponse));
        when(s3.updateModeledObject(any(), any(), any())).thenReturn(Single.just(putObjectResponse));

        TestObserver<Void> testObserver = processor.process(s3Type, docKey, objKey, "eTag").test();
        testObserver.awaitTerminalEvent();
        testObserver.assertComplete(); // Process should continue despite failure

        // Verifications
        verify(s3, times(1)).getUnmodeledObjectAsBytes(fileAttachmentBucketType, extractedTermsDocKey);
        verify(s3, times(1)).getUnmodeledObjectAsBytes(fileAttachmentBucketType, docKey);
        verify(s3, times(1)).putUnmodeledObjectAsBytes(eq(fileAttachmentBucketType), any(), eq(searchTerms.getBytes()));
        verify(s3, never()).updateModeledObject(any(), any(), any(), any());

        // Error handling flow verifications
        verify(s3, times(1)).getModeledObject(s3Type, objKey);
        verify(s3, times(1)).updateModeledObject(any(), any(), any());
        verify(elasticsearch, times(1)).index(eq(ESIndexTypeEnum.MUTABLE), anyList());
    }

    /**
     * Tests that the process stops when the eTag doesn't match during S3 update.
     * Ensures no updates are made to S3 or OpenSearch after the failure.
     */
    @Test
    public void testProcess_S3FailureWithOMLException() {
        S3TypeEnum s3Type = S3TypeEnum.DYNAMIC;
        String docKey = "/folder1/folder2/doc1";
        String extractedTermsDocKey = docKey + ".terms";
        String objKey = "/folder1/folder2/obj1";
        String docContent = "raw-document-content";
        String searchTerms = "dummy-search-terms";

        String dnpCityDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpCityDocType.data.json");
        JsonObject dnpCityData = JsonObject.fromJson(dnpCityDataStr).get();
        JsonObject dnpCityDataOriginal = dnpCityData.copy();

        BulkResponse bulkResponse = mock(BulkResponse.class);
        PutObjectResponse putObjectResponse = PutObjectResponse.builder().build();

        when(s3.getUnmodeledObjectAsBytes(fileAttachmentBucketType, extractedTermsDocKey)).thenReturn(Maybe.empty());
        when(s3.getUnmodeledObjectAsBytes(fileAttachmentBucketType, docKey)).thenReturn(Maybe.just(docContent.getBytes()));
        when(s3.putUnmodeledObjectAsBytes(eq(fileAttachmentBucketType), any(), eq(searchTerms.getBytes()))).thenReturn(Single.just(putObjectResponse));
        when(s3.getModeledObject(s3Type, objKey)).thenReturn(Maybe.just(dnpCityData), Maybe.just(dnpCityDataOriginal));
        when(s3.updateModeledObject(any(), any(), any(), any())).thenReturn(Single.error(new OptimisticLockingException("eTag doesn't matched")));
        when(s3.updateModeledObject(any(), any(), any())).thenReturn(Single.just(putObjectResponse));
        when(elasticsearch.index(eq(ESIndexTypeEnum.MUTABLE), anyList()))
                .thenReturn(Single.just(bulkResponse));


        TestObserver<Void> testObserver = processor.process(s3Type, docKey, objKey, "eTag").test();
        testObserver.awaitTerminalEvent();
        testObserver.assertComplete(); // Process should continue even if indexing fails

        // Verifications
        verify(s3, times(1)).getUnmodeledObjectAsBytes(fileAttachmentBucketType, extractedTermsDocKey);
        verify(s3, times(1)).getUnmodeledObjectAsBytes(fileAttachmentBucketType, docKey);
        verify(s3, times(1)).putUnmodeledObjectAsBytes(eq(fileAttachmentBucketType), any(), eq(searchTerms.getBytes()));
        verify(s3, times(1)).getModeledObject(s3Type, objKey); // One for success and one for failure
        verify(s3, times(1)).updateModeledObject(any(), any(), any(), any());
        verify(s3, never()).updateModeledObject(any(), any(), any()); // One for success and one for failure
        verify(elasticsearch, never()).index(eq(ESIndexTypeEnum.MUTABLE), anyList());
    }

    /**
     * Tests behavior when OpenSearch indexing fails.
     * Ensures that the process continues despite the failure.
     */
    @Test
    public void testProcess_IndexingFails() {
        S3TypeEnum s3Type = S3TypeEnum.DYNAMIC;
        String docKey = "/folder1/folder2/doc1";
        String extractedTermsDocKey = docKey + ".terms";
        String objKey = "/folder1/folder2/obj1";
        String docContent = "raw-document-content";
        String searchTerms = "dummy-search-terms";

        String dnpCityDataStr = ResourceUtils.loadResource("/elasticsearch/data/dnpCityDocType.data.json");
        JsonObject dnpCityData = JsonObject.fromJson(dnpCityDataStr).get();
        JsonObject dnpCityDataOriginal = dnpCityData.copy();

        BulkResponse bulkResponse = mock(BulkResponse.class);
        PutObjectResponse putObjectResponse = PutObjectResponse.builder().build();

        when(s3.getUnmodeledObjectAsBytes(fileAttachmentBucketType, extractedTermsDocKey)).thenReturn(Maybe.empty());
        when(s3.getUnmodeledObjectAsBytes(fileAttachmentBucketType, docKey)).thenReturn(Maybe.just(docContent.getBytes()));
        when(s3.putUnmodeledObjectAsBytes(eq(fileAttachmentBucketType), any(), eq(searchTerms.getBytes()))).thenReturn(Single.just(putObjectResponse));
        when(s3.updateModeledObject(any(), any(), any(), any())).thenReturn(Single.just(putObjectResponse));
        when(elasticsearch.index(eq(ESIndexTypeEnum.MUTABLE), anyList()))
                .thenReturn(Single.error(new RuntimeException("Indexing failed"))).thenReturn(Single.just(bulkResponse));
        when(s3.getModeledObject(s3Type, objKey)).thenReturn(Maybe.just(dnpCityData), Maybe.just(dnpCityDataOriginal));
        when(s3.updateModeledObject(any(), any(), any())).thenReturn(Single.just(putObjectResponse));

        TestObserver<Void> testObserver = processor.process(s3Type, docKey, objKey, "eTag").test();
        testObserver.awaitTerminalEvent();
        testObserver.assertComplete(); // Process should continue even if indexing fails

        // Verifications
        verify(s3, times(1)).getUnmodeledObjectAsBytes(fileAttachmentBucketType, extractedTermsDocKey);
        verify(s3, times(1)).getUnmodeledObjectAsBytes(fileAttachmentBucketType, docKey);
        verify(s3, times(1)).putUnmodeledObjectAsBytes(eq(fileAttachmentBucketType), any(), eq(searchTerms.getBytes()));
        verify(s3, times(1)).updateModeledObject(any(), any(), any(), any());
        verify(elasticsearch, times(2)).index(eq(ESIndexTypeEnum.MUTABLE), anyList());
        verify(s3, times(2)).getModeledObject(s3Type, objKey); // One for success and one for failure
        verify(s3, times(1)).updateModeledObject(any(), any(), any()); // One for success and one for failure
    }

}


