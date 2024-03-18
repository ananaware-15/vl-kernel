package com.tracelink.dnp.sdk.polyglot;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.polyglot.js.JavaScriptFileAdapter;
import org.apache.commons.io.FilenameUtils;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

public class FileAdapterFactory {

    private static final List<Supplier<FileAdapter>> FILE_ADAPTER_FACTORIES =
            Arrays.asList(JavaScriptFileAdapter::new, UncachedFileAdapter::new);

    private static final Map<String, FileAdapter> FILE_ADAPTERS;

    static {
        FILE_ADAPTERS = Maps.newHashMap();
        FILE_ADAPTER_FACTORIES.forEach(factory -> {
            FileAdapter fileAdapter = factory.get();
            fileAdapter.supportedFileExtensions().forEach(ext -> FILE_ADAPTERS.put(ext, fileAdapter));
        });
    }

    /**
     * Get the FileAdapter for the file represented by the given path.
     *
     * @param path - File path
     * @return FileAdapter
     */
    public static FileAdapter getAdapterForFile(Path path) {
        String extension = FilenameUtils.getExtension(path.getFileName().toString());
        return FILE_ADAPTERS.get(extension);
    }
}
