package com.tracelink.dnp.sdk.context.worldview.tika;

import io.reactivex.observers.TestObserver;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.InjectMocks;
import org.mockito.MockitoAnnotations;
import org.mockito.junit.MockitoJUnitRunner;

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
}
