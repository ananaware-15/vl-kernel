package com.tracelink.dnp.sdk.context.worldview.tika;


import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.tika.Tika;

import java.io.File;
import java.io.FileInputStream;
import java.util.HashSet;
import java.util.Set;

public class FileProcessor {

    private final FileParser fileParser;
    private final LanguageDetector languageDetector;

    // Set of blacklisted MIME types (executable files and others you want to block)
    private static final Set<String> BLACKLISTED_FILE_TYPES = new HashSet<>();

    static {
        // Add blacklisted MIME types
        BLACKLISTED_FILE_TYPES.add("application/x-msdownload");          // Executable files (.exe, .dll)
        BLACKLISTED_FILE_TYPES.add("application/java-archive");          // Java JAR files (.jar)
        BLACKLISTED_FILE_TYPES.add("application/x-sh");                  // Shell scripts (.sh)
        BLACKLISTED_FILE_TYPES.add("application/x-msdos-program");       // DOS executables (.bat, .cmd)
        BLACKLISTED_FILE_TYPES.add("application/vnd.microsoft.portable-executable"); // Portable Executables (.exe,
        // .dll)
        BLACKLISTED_FILE_TYPES.add("application/x-python-code");         // Python compiled files (.pyc, .pyo)
        BLACKLISTED_FILE_TYPES.add("application/x-perl");                // Perl scripts (.pl)
        BLACKLISTED_FILE_TYPES.add("application/x-php");                 // PHP scripts (.php)
        BLACKLISTED_FILE_TYPES.add("application/x-ruby");                // Ruby scripts (.rb)
        BLACKLISTED_FILE_TYPES.add("application/x-powershell");          // PowerShell scripts (.ps1)
        BLACKLISTED_FILE_TYPES.add("application/x-csh");                 // C-shell scripts (.csh)
        BLACKLISTED_FILE_TYPES.add("application/x-msinstaller");         // Windows installer files (.msi)
        BLACKLISTED_FILE_TYPES.add("application/x-dosexec");             // DOS executables (.com)
        BLACKLISTED_FILE_TYPES.add("application/x-bash");                // Bash scripts (.bash)
        BLACKLISTED_FILE_TYPES.add("application/x-elf");                 // ELF binaries (Linux executables)
        BLACKLISTED_FILE_TYPES.add("application/vnd.apple.installer+xml"); // macOS installer files (.pkg)
        BLACKLISTED_FILE_TYPES.add("application/x-mach-binary");         // macOS binaries (.dmg, .bin)
        BLACKLISTED_FILE_TYPES.add("application/x-ms-shortcut");         // Windows shortcut files (.lnk)
        // Add more as needed
    }

    public FileProcessor(FileParser fileParser, LanguageDetector languageDetector) {
        this.fileParser = fileParser;
        this.languageDetector = languageDetector;
    }

    /**
     * Process a file synchronously and return the result if file type is allowed.
     *
     * @param file the file to process
     * @return FileProcessingResult the result of file processing
     * @throws FileProcessingException if an error occurs during processing or if the file is blacklisted
     */
    public FileProcessingResult processFile(File file) throws FileProcessingException {
        // Check if the file type is blacklisted
        if (isFileBlacklisted(file)) {
            // Need to change 2nd parameter
            throw new FileProcessingException("File type is blacklisted: " + file.getName(), new RuntimeException());
        }

        System.out.println("processFile:" + Thread.currentThread().getName());


        FileProcessingResult result = fileParser.extractContent(file); // Parse the file
        String language = languageDetector.detectLanguage(result.getContent()); // Detect language
        // Set detected language
        result.setLanguage(language);
        return result;
    }

    /**
     * Asynchronous file processing with blacklist check.
     *
     * @param file the file to process
     * @return a Single that emits the processing result
     * @throws InterruptedException InterruptedException
     */
    public Single<FileProcessingResult> processFileRx(File file) {
        return Single.fromCallable(() -> processFile(file)) // Asynchronous processing
                .subscribeOn(Schedulers.io()) // Perform file processing on an I/O thread
                .observeOn(Schedulers.computation()); // Process results on a computation thread
    }

    /**
     * Check if the file type is blacklisted based on its MIME type.
     *
     * @param file the file to check
     * @return true if the file is blacklisted, false otherwise
     * @throws FileProcessingException if unable to determine MIME type
     */
    private boolean isFileBlacklisted(File file) throws FileProcessingException {
        try {
            String mimeType = getMimeType(file);
            return BLACKLISTED_FILE_TYPES.contains(mimeType); // Check against the blacklist
        } catch (Exception e) {
            System.out.println("Error determining file type for: " + file.getName() + ", Error:" + e);
            throw new FileProcessingException("Error determining file type for: " + file.getName(), e);
        }
    }

    /**
     * Get the MIME type of a file using Apache Tika.
     *
     * @param file the file to determine the MIME type for
     * @return the MIME type as a String
     * @throws Exception if an error occurs while detecting the MIME type
     */
    private String getMimeType(File file) throws Exception {
        try (FileInputStream inputStream = new FileInputStream(file)) {
            Tika tika = new Tika();
            String mimeType = tika.detect(inputStream, file.getName());
            System.out.println("getMimeType mimeType:" + mimeType);
            return mimeType;
        }
    }
}




