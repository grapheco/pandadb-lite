package org.grapheco.pandadb.server.web.model.file;

import lombok.Data;

/**
 * @author tmf
 * @description:
 * @date 2024-11-05
 */
@Data
public class FileUploadDTO {
    // 文件Base64编码
    private String fileData = "";

    // 上传文件：文件夹路径+文件名
    // 上传文件夹：文件夹路径
    private String filePath;
}
