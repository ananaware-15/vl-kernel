package com.tracelink.tde.sdk.utils;

import com.tracelink.tde.sdk.functional.Try;
import org.apache.commons.io.FileUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.Charset;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.Iterator;
import java.util.Optional;
import java.util.stream.Stream;


public class ResourceUtils {

    private static String streamToString(InputStream is) {
        return Try.of(() -> IOUtils.toString(is, Charset.defaultCharset())).orElse("");
    }

    /**
     * Load resource file to string.
     * @param location - Location of the resource to load
     * @return Stringified version of resource file
     */
    public static String loadResource(String location) {
        String locationProcessed = location.startsWith("/") ? location : "/" + location;
        return Optional.ofNullable(ResourceUtils.class.getResourceAsStream(locationProcessed))
                .map(ResourceUtils::streamToString)
                .orElse("");
    }

    /**
     * Method takes in a directory from the jar and copies it to the output directory, preserving the original
     * file structure. Will not copy the base directory itself, just its children.
     *
     * @param pathToOutputDirectory - where you want the files to go
     * @param resourceDirectory     - the directory in resources you want to copy
     */
    public static void copyContentsResourceDirectory(String resourceDirectory, String pathToOutputDirectory) {
        String locationProcessed = resourceDirectory.startsWith("/") ? resourceDirectory : "/" + resourceDirectory;

        try {
            Path myPath = ResourceUtils.setUpFileSystem(locationProcessed);
            Stream<Path> walk = Files.walk(myPath);
            for (Iterator<Path> it = walk.iterator(); it.hasNext(); ) {
                Try.run(() -> ResourceUtils.processFile(it.next(),
                        locationProcessed,
                        myPath.toString(),
                        pathToOutputDirectory));

            }

        } catch (URISyntaxException | IOException e) {
            e.printStackTrace();
        }

    }

    /**
     * Helper method that loads the contents of a file, creates a new file at pathToOutputDirectory,
     * and fills in the file contents to match the original contents found at the location represented by fileString
     */
    private static void processFile(Path originalFilePath, String locationProcessed,
                                    String pathString, String pathToOutputDirectory) throws IOException {
        String fileString = String.valueOf(originalFilePath);
        //check if file is base directory - we dont' want to copy that
        if (!fileString.equals(locationProcessed)) {

            //get original contents from jar
            String fileContents = loadResource(fileString);

            //update file path to be output path
            fileString = pathToOutputDirectory + StringUtils.removeStart(fileString, pathString);
            File file = new File(fileString);

            if (Files.isDirectory(originalFilePath)) {
                //file is a directory
                if (!file.exists()) {
                    file.mkdirs();
                }
            } else {
                if (!file.exists()) {
                    file.createNewFile();
                }
                //not a directory -> fill in the contents
                FileUtils.writeStringToFile(file, fileContents, Charset.defaultCharset());
            }
        }
    }

    /**
     * Helper method that sets up a FileSystem at the destination location if one doesn't already exist.
     */
    private static Path setUpFileSystem(String locationProcessed) throws IOException, URISyntaxException {
        //todo -> break this out into a separate function
        URI uri = ResourceUtils.class.getResource(locationProcessed).toURI();
        Path myPath;
        if (uri.getScheme().equals("jar")) {
            FileSystem fileSystem = Try.of(() -> FileSystems.getFileSystem(uri)).orElse((FileSystem) null);
            if (fileSystem == null || !fileSystem.isOpen()) {
                fileSystem = FileSystems.newFileSystem(uri, Collections.emptyMap());
            }
            myPath = fileSystem.getPath(locationProcessed);
        } else {
            myPath = Paths.get(uri);
        }
        return myPath;
    }
}
