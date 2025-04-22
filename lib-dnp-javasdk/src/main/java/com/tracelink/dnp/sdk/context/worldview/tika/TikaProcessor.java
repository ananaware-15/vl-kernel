package com.tracelink.dnp.sdk.context.worldview.tika;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.tika.Tika;
import org.apache.tika.exception.WriteLimitReachedException;
import org.apache.tika.language.detect.LanguageResult;
import org.apache.tika.language.detect.LanguageDetector;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.parser.AutoDetectParser;
import org.apache.tika.sax.BodyContentHandler;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Set;

public class TikaProcessor {

    private static final int MAX_OUTPUT_MB = 10;
    private static final int MAX_CHARS = MAX_OUTPUT_MB * 1024 * 1024; // Roughly 10MB worth of characters

    private static final TikaProcessor INSTANCE;

    static {
        try {
            INSTANCE = new TikaProcessor();
        } catch (IOException e) {
            throw new ExceptionInInitializerError("Failed to initialize TikaProcessor: " + e.getMessage());
        }
    }

    public static TikaProcessor getInstance() {
        return INSTANCE;
    }

    private final ContextLogger logger = DnpLoggerFactory.builder().createLogger("TikaProcessor");

    // Set of blacklisted MIME types (executable files and others you want to block)
    public static final Set<String> BLACKLISTED_FILE_TYPES = Set.of(
            "application/x-msdownload", "application/java-archive", "application/x-sh",
            "application/x-msdos-program", "application/vnd.microsoft.portable-executable",
            "application/x-python-code", "application/x-perl", "application/x-php",
            "application/x-ruby", "application/x-powershell", "application/x-csh",
            "application/x-msinstaller", "application/x-dosexec", "application/x-bash",
            "application/x-elf", "application/vnd.apple.installer+xml",
            "application/x-mach-binary", "application/x-ms-shortcut"
    );

    private final AutoDetectParser parser;
    private final LanguageDetector languageDetector;
    private final Tika tika;

    private TikaProcessor() throws IOException {
        this.parser = new AutoDetectParser();
        this.languageDetector = LanguageDetector.getDefaultLanguageDetector();
        this.languageDetector.loadModels();
        this.tika = new Tika();
    }

    /**
     * Process a file synchronously and return the result if file type is allowed.
     *
     * @param bytes the file to process
     * @return FileProcessingResult the result of file processing
     * @throws TikaProcessingException if an error occurs during processing or if the file is blacklisted
     */
    public Single<TikaProcessingResult> process(byte[] bytes) {
        return getMimeType(bytes)
                .flatMap(mimeType -> isMimeTypeBlacklisted(mimeType)
                        .flatMap(isBlacklisted -> {
                            if (isBlacklisted) {
                                return Single.error(new TikaProcessingException("File type is blacklisted: "
                                        + mimeType));
                            }
                            return tikaProcess(bytes);
                        })
                )
                .subscribeOn(Schedulers.io())
                .observeOn(Schedulers.computation());
    }

    private Single<Boolean> isMimeTypeBlacklisted(String mimeType) {
        return Single.fromCallable(() -> BLACKLISTED_FILE_TYPES.contains(mimeType))
                .subscribeOn(Schedulers.io());
    }

    private Single<String> getMimeType(byte[] file) {
        return Single.fromCallable(() -> {
            try (InputStream inputStream = new ByteArrayInputStream(file)) {
                String mimeType = tika.detect(inputStream);
                logger.info("Detected MIME Type: {}", mimeType);
                return mimeType;
            }
        }).subscribeOn(Schedulers.io());
    }

    private Single<TikaProcessingResult> tikaProcess(byte[] bytes) {
        return Single.fromCallable(() -> {
            if (bytes.length == 0) {
                logger.debug("Empty byte array received for Tika processing. "
                        + "Returning empty TikaProcessingResult.");
                return TikaProcessingResult.empty();
            }

            Metadata metadata = new Metadata();
            BodyContentHandler handler = new BodyContentHandler(MAX_CHARS);

            try (InputStream inputStream = new ByteArrayInputStream(bytes)) {
                parser.parse(inputStream, handler, metadata);
            } catch (WriteLimitReachedException e) {
                logger.warn("Tika write limit reached. Content truncated to 10 MB.");
                // No need to rethrow, we still use the truncated content
            } catch (Exception e) {
                throw new TikaProcessingException("Failed to parse content", e);
            }

            String content = ContentCleaner.cleanContent(handler.toString());
            String language = detectLanguage(content);

            logger.info("Extracted Content: {}", content);
            logger.info("Extracted Metadata: {}", metadata);
            logger.info("Detected Language: {}", language);

            return new TikaProcessingResult(content, metadata, language);
        }).subscribeOn(Schedulers.io());
    }

    private String detectLanguage(String content) {
        LanguageResult result = languageDetector.detect(content);
        return result.isReasonablyCertain() ? result.getLanguage() : "Unknown";
    }
}
