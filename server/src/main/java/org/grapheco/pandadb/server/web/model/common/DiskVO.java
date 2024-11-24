package org.grapheco.pandadb.server.web.model.common;

import lombok.AllArgsConstructor;
import lombok.Data;

/**
 * @author tmf
 * @description:
 * @date 2024-10-10
 */
@Data
@AllArgsConstructor
public class DiskVO {
    private String total;

    private String used;
}
