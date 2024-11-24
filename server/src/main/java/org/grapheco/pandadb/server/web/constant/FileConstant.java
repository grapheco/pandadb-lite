package org.grapheco.pandadb.server.web.constant;

import org.grapheco.pandadb.PandaInstanceContext;

import java.io.File;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * @author tmf
 * @description:
 * @date 2024-10-17
 */
public class FileConstant {
    // 上传的文件保存的路径
    public static String FILE_PATH;

    // 文件类型对应的CONTENT_TYPE
    public static Map<String, String> CONTENT_TYPE = new HashMap<>();

    // 允许上传的文件类型
    public static Set<String> WHITE_FILE_TYPE_SET = new HashSet<>();

    // 开启上传文件类型限制
    public static boolean OPEN_FILE_TYPE_FILTER = true;

    // 如果MAX_DEPTH=3, FILE_PATH + /a/b/c是最深的结构，如果 FILE_PATH + /a/b/c/d则报错
    public static int MAX_DEPTH = 5;

    static {
        // 初始化创建文件夹
        handleFilePath();

        // 初始化文件类型对应的CONTENT_TYPE
        handleContentType();

        // 初始化运行上传的文件类型
        handleWhiteFileType();
    }

    private static void handleWhiteFileType(){
        WHITE_FILE_TYPE_SET.add("jpg");
        WHITE_FILE_TYPE_SET.add("jpeg");
        WHITE_FILE_TYPE_SET.add("png");
        WHITE_FILE_TYPE_SET.add("gif");
        WHITE_FILE_TYPE_SET.add("bmp");
        WHITE_FILE_TYPE_SET.add("webp");
        WHITE_FILE_TYPE_SET.add("svg");
        WHITE_FILE_TYPE_SET.add("tiff");
    }

    private static void handleFilePath(){
        FILE_PATH = PandaInstanceContext.getPandaHome() + "/static";
        File folder = new File(FILE_PATH);
        if (!folder.exists()) {
            folder.mkdirs();
        }
    }

    private static void handleContentType(){
        CONTENT_TYPE.put("txt", "text/plain");
        CONTENT_TYPE.put("html", "text/html");
        CONTENT_TYPE.put("htm", "text/html");
        CONTENT_TYPE.put("css", "text/css");
        CONTENT_TYPE.put("js", "application/javascript");
        CONTENT_TYPE.put("json", "application/json");
        CONTENT_TYPE.put("xml", "application/xml");
        CONTENT_TYPE.put("pdf", "application/pdf");
        CONTENT_TYPE.put("doc", "application/msword");
        CONTENT_TYPE.put("docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document");
        CONTENT_TYPE.put("xls", "application/vnd.ms-excel");
        CONTENT_TYPE.put("xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet");
        CONTENT_TYPE.put("ppt", "application/vnd.ms-powerpoint");
        CONTENT_TYPE.put("pptx", "application/vnd.openxmlformats-officedocument.presentationml.presentation");

        CONTENT_TYPE.put("gif", "image/gif");
        CONTENT_TYPE.put("jpg", "image/jpeg");
        CONTENT_TYPE.put("jpeg", "image/jpeg");
        CONTENT_TYPE.put("png", "image/png");
        CONTENT_TYPE.put("bmp", "image/bmp");
        CONTENT_TYPE.put("tiff", "image/tiff");
    }

}
