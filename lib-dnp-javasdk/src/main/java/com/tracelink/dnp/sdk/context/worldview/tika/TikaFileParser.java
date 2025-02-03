package com.tracelink.dnp.sdk.context.worldview.tika;

import org.apache.tika.metadata.Metadata;
import org.apache.tika.parser.AutoDetectParser;
import org.apache.tika.sax.BodyContentHandler;

import java.io.File;
import java.io.FileInputStream;

public class TikaFileParser implements FileParser {

    private static final TikaFileParser INSTANCE = new TikaFileParser();
    private final AutoDetectParser parser;

    private TikaFileParser() {
        this.parser = new AutoDetectParser();
    }

    public static TikaFileParser getInstance() {
        return INSTANCE;
    }

    @Override
    public FileProcessingResult extractContent(File file) throws FileProcessingException {
        try (FileInputStream inputStream = new FileInputStream(file)) {
            Metadata metadata = new Metadata();
            BodyContentHandler handler = new BodyContentHandler();
            parser.parse(inputStream, handler, metadata);
            System.out.println("metadata:" + metadata);
            return new FileProcessingResult(ContentCleaner.cleanContent(handler.toString()), metadata);
        } catch (Exception e) {
            throw new FileProcessingException("Error processing file: " + file.getName(), e);
        }
    }
}


