package org.grapheco.pandadb.server.web.model.file;

import lombok.Data;

/**
 * @author tmf
 * @description:
 * @date 2024-11-05
 */
@Data
public class FileDelDTO {
    // 删除文件： 文件夹路径+文件名
    // 删除文件夹： 文件夹路径
    private String filePath;
}
