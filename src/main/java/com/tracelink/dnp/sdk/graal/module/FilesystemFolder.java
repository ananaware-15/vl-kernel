package com.tracelink.dnp.sdk.graal.module;

import org.apache.commons.io.IOUtils;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.charset.Charset;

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
        File folder = new File(root, name);
        if (!folder.exists()) {
            return null;
        }

        return new FilesystemFolder(folder, this, getPath() + name + File.separator, encoding);
    }

    /**
     * Create a new FilesystemFolder using the given full-path directory.
     *
     * @param root - Root directory
     * @return New FilesystemFolder instance
     */
    public static FilesystemFolder create(String root) {
        File absolute = new File(root).getAbsoluteFile();
        return new FilesystemFolder(absolute, null,
                absolute.getPath() + File.separator, Charset.defaultCharset().name());
    }
}
