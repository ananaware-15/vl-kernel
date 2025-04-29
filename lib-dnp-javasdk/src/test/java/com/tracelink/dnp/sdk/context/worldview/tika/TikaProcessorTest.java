package com.tracelink.dnp.sdk.context.worldview.tika;

import io.reactivex.observers.TestObserver;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.InjectMocks;
import org.mockito.MockitoAnnotations;
import org.mockito.junit.MockitoJUnitRunner;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.Assert.*;

/**
 * Unit tests for {@link TikaProcessor}, validating singleton behavior, content processing,
 * and content cleaning functionality.
 */
@RunWith(MockitoJUnitRunner.class)
public class TikaProcessorTest {

    @InjectMocks
    private TikaProcessor tikaProcessor;

    private final byte[] sampleFileBytes = "Test content".getBytes(StandardCharsets.UTF_8);

    /**
     * Initializes the TikaProcessor singleton instance before each test.
     */
    @Before
    public void setUp() throws Exception {
        MockitoAnnotations.initMocks(this);
        tikaProcessor = TikaProcessor.getInstance();
    }

    /**
     * Tests that TikaProcessor follows the singleton pattern.
     */
    @Test
    public void testSingletonInstance() {
        TikaProcessor instance1 = TikaProcessor.getInstance();
        TikaProcessor instance2 = TikaProcessor.getInstance();
        assertSame("TikaProcessor should be a singleton instance", instance1, instance2);
    }

    /**
     * Tests processing of a valid file and verifies the resulting content, metadata, and language.
     */
    @Test
    public void testProcessFileRx_ValidFile() {
        // Act: Call processFileRx and subscribe to TestObserver
        TestObserver<TikaProcessingResult> testObserver = tikaProcessor.process(sampleFileBytes).test();

        // Wait for emission and assert terminal event
        testObserver.awaitTerminalEvent();

        // Assert that processing completes successfully with no errors
        testObserver.assertComplete();
        testObserver.assertNoErrors();
        testObserver.assertValueCount(1); // Ensure exactly one result is emitted

        // Assert specific properties of the emitted value
        testObserver.assertValue(result ->
                result != null &&
                        result.getContent() != null && !result.getContent().isEmpty() &&  // Content should not be empty
                        result.getMetadata() != null && result.getMetadata().names().length > 0 && // Metadata should not be null
                        result.getLanguage() != null && !result.getLanguage().isEmpty() // Language should not be empty
        );
    }

    /**
     * Tests processing of a blacklisted file format and expects an exception.
     */
    @Test
    public void testProcessFileRx_BlacklistedFile() {
        byte[] blacklistedFile = new byte[]{0x4D, 0x5A}; // "MZ" (EXE file magic bytes)

        TestObserver<TikaProcessingResult> testObserver = tikaProcessor.process(blacklistedFile).test();

        // Wait for emission and assert terminal event
        testObserver.awaitTerminalEvent();
        testObserver.assertError(TikaProcessingException.class);
        testObserver.assertNotComplete();
    }

    /**
     * Tests processing of an empty file and verifies the results are empty but successful.
     */
    @Test
    public void testProcessFileRx_EmptyFile() {
        byte[] emptyFile = new byte[0];

        // Act: Call processFileRx and subscribe to TestObserver
        TestObserver<TikaProcessingResult> testObserver = tikaProcessor.process(emptyFile).test();

        // Wait for emission and assert terminal event
        testObserver.awaitTerminalEvent();

        // Assert that processing completes successfully with no errors
        testObserver.assertComplete();
        testObserver.assertNoErrors();
        testObserver.assertValueCount(1); // Ensure exactly one result is emitted

        // Assert specific properties of the emitted value
        testObserver.assertValue(result ->
                result != null &&
                        result.getContent() != null && result.getContent().isEmpty() &&  // Content should not be empty
                        result.getMetadata() != null && result.getMetadata().names().length == 0 && // Metadata should not be null
                        result.getLanguage() != null && result.getLanguage().isEmpty() // Language should not be empty
        );
    }

    /**
     * Tests the cleanContent method to ensure excess whitespace is removed and text is converted to lowercase.
     */
    @Test
    public void testCleanContent() {
        String rawContent = "   This  is   a   test  ";
        String cleanedContent = ContentCleaner.cleanContent(rawContent);

        assertEquals("this is a test", cleanedContent);
    }

    /**
     * Tests the processing of a large file (>10MB) and verifies that the output content
     * is truncated to 10MB without throwing any errors.
     * <p>
     * Note for local execution:
     * - To run this test locally, update the test file with a valid file larger than 10 MB
     * and ensure the path below is updated accordingly.
     */
    @Ignore("Enable this when running locally. Ensure the large file is updated and referenced correctly.")
    @Test
    public void testProcessFileRx_LargeFileTruncatedTo10MB() throws Exception {
        byte[] largeFileBytes = readFileFromResources("large-file-path"); // Ensure file size > 20MB

        TestObserver<TikaProcessingResult> testObserver = tikaProcessor.process(largeFileBytes).test();
        testObserver.awaitTerminalEvent();

        testObserver.assertComplete();
        testObserver.assertNoErrors();
        testObserver.assertValueCount(1);

        testObserver.assertValue(result ->
                result != null &&
                        result.getContent() != null &&
                        result.getContent().getBytes(StandardCharsets.UTF_8).length <= 10 * 1024 * 1024
        );
    }

    /**
     * Reads a file from the test resources directory.
     *
     * @param fileName Name of the file relative to the test resources folder.
     * @return Byte array representing the file content.
     * @throws IOException if the file cannot be read.
     */
    private byte[] readFileFromResources(String fileName) throws IOException {
        try (InputStream inputStream = getClass().getClassLoader().getResourceAsStream(fileName)) {
            assertNotNull("Test file not found: " + fileName, inputStream);
            return inputStream.readAllBytes();
        }
    }

}
