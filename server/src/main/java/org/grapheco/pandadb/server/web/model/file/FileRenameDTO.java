package org.grapheco.pandadb.server.web.model.file;

import lombok.Data;

/**
 * @author tmf
 * @description:
 * @date 2024-10-25
 */
@Data
public class FileRenameDTO {
    private String oldFilePath;

    private String newFilePath;
}
