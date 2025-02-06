package com.tracelink.dnp.sdk.context.worldview.tika;

import org.apache.tika.parser.executable.ExecutableParser;

import java.io.File;

public class Main {


    /**
     *
     * @param args args
     * @throws InterruptedException InterruptedException
     */
    public static void main(String[] args) throws InterruptedException {
        FileParser fileParser = TikaFileParser.getInstance(); // Singleton instance
        LanguageDetector languageDetector = TikaLanguageDetector.getInstance(); // Singleton instance

        FileProcessor processor = new FileProcessor(fileParser, languageDetector);

//        File file = new File("/Users/rpastagiya/Downloads/TekMeals Lunch Service Login Demo.pdf");
//        File file = new File("/Users/rpastagiya/Downloads/קובץ בדיקה.pdf");
//        File file = new File("/Users/rpastagiya/Downloads/Prod Bucket details.xlsx");
//        File file = new File("/Users/rpastagiya/Downloads/sample_word.docx");
//        File file = new File("/Users/rpastagiya/Downloads/sample_txt.txt");
//        File file = new File("/Users/rpastagiya/Downloads/Upload Group Template.pdf");
//        File file = new File("/Users/rpastagiya/Downloads/Scenarios for Demo MSR.html");
//        File file = new File("/Users/rpastagiya/Downloads/Example Rot Schema.json");
//        File file = new File("/Users/rpastagiya/Downloads/docker-wv-server-5.46.0-SNAPSHOT-fat.jar");
        File file = new File("/Users/rpastagiya/Downloads/Archive.zip");
//        File file = new File("/Users/rpastagiya/Downloads/messageProcessingId.csv");
//        File file = new File("/Users/rpastagiya/Downloads/messageProcessingId-wrong.csv");
        System.out.println("main:" + Thread.currentThread().getName());
        processor.processFileRx(file)
                .subscribe(result -> {
                            System.out.println("result:" + Thread.currentThread().getName());
                            System.out.println("Content: " + result.getContent());
                            System.out.println("Content length: " + result.getContent().length());
                            System.out.println("Language: " + result.getLanguage());
                        }, error -> {
                            System.out.println("Error:" + Thread.currentThread().getName());
                            System.err.println("Error: " + error);
                        }
            );
        Thread.sleep(10000);
    }
}


