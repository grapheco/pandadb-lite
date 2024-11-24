package org.grapheco.pandadb.server.web.model.file;

import lombok.Data;

/**
 * @author tmf
 * @description:
 * @date 2024-11-05
 */
@Data
public class FileDownloadDTO {
    // 文件夹路径+文件名
    private String filePath;
}
