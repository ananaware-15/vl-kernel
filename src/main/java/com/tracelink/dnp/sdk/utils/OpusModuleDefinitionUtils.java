package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.models.moduledef.OpusModuleDefinition;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.io.FileUtils;

import java.io.File;
import java.nio.charset.Charset;
import java.nio.file.Path;

public class OpusModuleDefinitionUtils {

    @FunctionalInterface
    public interface DecodeValueCallback<T> {
        Try<T> decode(String encoded, Class<T> target);
    }

    /**
     * Read OpusModuleDefinition file from disk and decode to class.
     *
     * @param deployedAt - Deployment location
     * @param filename   - Definition filename
     * @param decoder    - Decoder to use
     * @return OpusModuleDefinition
     */
    public static Try<OpusModuleDefinition> loadModuleDefinition(String deployedAt,
                                                                 String filename,
                                                                 DecodeValueCallback<OpusModuleDefinition> decoder) {
        String opusModuleDef = Path.of(deployedAt, filename).toString();
        return Try.of(() -> FileUtils.readFileToString(new File(opusModuleDef), Charset.defaultCharset()))
                .flatMap(yml -> decoder.decode(yml, OpusModuleDefinition.class));
    }
}
