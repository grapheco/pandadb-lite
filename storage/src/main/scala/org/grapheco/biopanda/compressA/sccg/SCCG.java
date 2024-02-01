package org.grapheco.biopanda.compressA.sccg;

import org.grapheco.biopanda.compressA.sccg.methods.SCCGC;
import org.grapheco.biopanda.compressA.sccg.methods.SCCGD;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class SCCG {


    /***
     * return mid position sequence
     * @param targetFilePath tar
     * @param referenceFilePath ref
     * @return mid position sequence
     * @throws IOException _
     * @throws InterruptedException _
     */
    public void compress(String targetFilePath, String referenceFilePath) throws IOException, InterruptedException {

        File file = new File(targetFilePath);
        String targetParentDirectory = file.getParent();

        String tempPath = targetParentDirectory + "/temp";
        Path tempFolder = Paths.get(tempPath);
        if (!Files.exists(tempFolder)) {
            Files.createDirectory(tempFolder);
        }

        SCCGC.compress(referenceFilePath,targetFilePath,tempPath);

//        String fileName = file.getName();
//        String zipFileName = tempPath+"/"+fileName+".7z";
//
//
//        CompressTools.decompressUse7za(zipFileName,tempPath);
//
//        String midResultPath = tempPath+"/"+fileName;
//
//        try (BufferedReader reader = new BufferedReader(new FileReader(midResultPath))) {
//            reader.readLine();
//            reader.readLine();
//
//            StringBuilder mergedContent = new StringBuilder();
//            String line;
//            while ((line = reader.readLine()) != null) {
//                mergedContent.append(line).append(System.lineSeparator());
//            }
//            System.out.println(tempFolder);
//            reader.close();
//            // delete temp folder
//            deleteFolder(tempFolder);
//
//            return mergedContent.toString();
//        }
    }

    public void decompress(String referenceFilePath, String filePath, String decompressDirectory) throws IOException, InterruptedException {
        SCCGD.decompress(referenceFilePath,filePath,decompressDirectory);
    }





    /***
     * delete folder & all file in folder
     * @param folder  _
     */
    private static void deleteFolder(Path folder) {
        try {
            Files.walk(folder)
                    .sorted((a, b) -> b.compareTo(a))
                    .forEach(file -> {
                        try {
                            Files.delete(file);
                        } catch (IOException e) {
                            e.printStackTrace();
                        }
                    });
        } catch (IOException e) {
            e.printStackTrace();
        }

    }

}
