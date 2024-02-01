package org.grapheco.biopanda.compressA.sccg.tools;


import org.apache.commons.compress.archivers.sevenz.SevenZArchiveEntry;
import org.apache.commons.compress.archivers.sevenz.SevenZFile;
import org.apache.commons.compress.archivers.sevenz.SevenZOutputFile;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;

/**
 * @author cai584770
 * @date 2024/1/29 12:07
 * @Version
 */
public class CompressTools {

    public static void use7ZipCompress(String filePath) throws IOException {
        File zipFile = new File(filePath);
        if (!zipFile.exists()) {
            System.out.println("zip file Not found!");
            return;
        }

        String outputFileName = filePath+".7z";
        compressUse7za(filePath,outputFileName);
    }


    public static void use7ZipDeCompress(String filePath, String outputDirectory) throws IOException {
        File zipFile = new File(filePath);
        if (!zipFile.exists()) {
            System.out.println("zip file Not found!");
            return;
        }

       decompressUse7za(filePath,outputDirectory);
    }

    /*** 7z compress
     *
     * @param inputFilePath
     * @param outputFilePath
     * @throws IOException
     */
    public static void compressUse7za(String inputFilePath, String outputFilePath)
        throws IOException {
        try (SevenZOutputFile out = new SevenZOutputFile(new File(outputFilePath))) {
//            SevenZArchiveEntry entry = out.createArchiveEntry(new File(inputFilePath), "entryName");
            String sourceFileName = new File(inputFilePath).getName();
            SevenZArchiveEntry entry = out.createArchiveEntry(new File(inputFilePath), sourceFileName);

            out.putArchiveEntry(entry);

            try (FileInputStream in = new FileInputStream(new File(inputFilePath))) {
                byte[] buffer = new byte[8192];
                int count;
                while ((count = in.read(buffer)) > 0) {
                    out.write(buffer, 0, count);
                }
            }

            out.closeArchiveEntry();
        }
    }

    /***7z decompress
     *
     * @param inputFilePath
     * @param outputDirectory
     * @throws IOException
     */
    public static void decompressUse7za(String inputFilePath, String outputDirectory)
            throws IOException {
        try (SevenZFile sevenZFile = new SevenZFile(new File(inputFilePath))) {
            SevenZArchiveEntry entry;
            while ((entry = sevenZFile.getNextEntry()) != null) {
                byte[] content = new byte[(int) entry.getSize()];
                sevenZFile.read(content, 0, content.length);

                File outputFile = new File(outputDirectory, entry.getName());
                try (FileOutputStream out = new FileOutputStream(outputFile)) {
                    out.write(content);
                }
            }
        }
    }

    /*** get file name prefix
     *
     * @param fileName
     * @return
     */
    private static String getFileNamePrefix(String fileName) {
        int lastDotIndex = fileName.lastIndexOf('.');
        if (lastDotIndex != -1) {
            return fileName.substring(0, lastDotIndex);
        } else {
            return fileName;
        }
    }

}
