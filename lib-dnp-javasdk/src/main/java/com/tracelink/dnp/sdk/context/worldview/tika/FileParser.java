package com.tracelink.dnp.sdk.context.worldview.tika;

import java.io.File;

public interface FileParser {
    FileProcessingResult extractContent(File file) throws FileProcessingException;
}


