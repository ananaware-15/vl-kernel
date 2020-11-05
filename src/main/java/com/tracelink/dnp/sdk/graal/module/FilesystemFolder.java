package com.tracelink.dnp.sdk.graal.module;

import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

public class FilesystemFolder extends AbstractFolder {
    private final File root;
    private final String encoding;

    private FilesystemFolder(File root, Folder parent, String path, String encoding) {
        super(parent, path);
        this.root = root;
        this.encoding = encoding;
    }

    @Override
    public String getFile(String name) {
        File file = new File(root, name);

        try {
            try (FileInputStream stream = new FileInputStream(file)) {
                return IOUtils.toString(stream, encoding);
            }
        } catch (IOException ex) {
            return null;
        }
    }

    @Override
    public Folder getFolder(String name) {
        List<String> parts = Arrays.stream(name.split("/"))
                .filter(StringUtils::isNotEmpty)
                .filter(part -> !part.equals("."))
                .collect(Collectors.toList());
        return getFolder(this, parts);
    }

    private Folder getFolder(Folder parent, List<String> parts) {
        String name = parts.remove(0);
        String path = Path.of(parent.getPath(), name).normalize().toString() + File.separator;
        File folder = new File(path);
        if (!folder.exists()) {
            return null;
        }

        return parts.isEmpty()
                ? new FilesystemFolder(folder, parent, path, encoding)
                : getFolder(getFolder(folder, parent), parts);
    }

    private Folder getFolder(File folder, Folder parent) {
        return new FilesystemFolder(folder, parent, folder.getPath() + File.separator, encoding);
    }

    /**
     * Create a new FilesystemFolder using the given full-path directory.
     *
     * @param root - Root directory
     * @return New FilesystemFolder instance
     */
    public static FilesystemFolder create(String root) {
        String absoluteRoot = Path.of(root).toAbsolutePath().normalize().toString() + File.separator;
        File absolute = new File(absoluteRoot);
        return new FilesystemFolder(absolute, null, absoluteRoot, Charset.defaultCharset().name());
    }
}
