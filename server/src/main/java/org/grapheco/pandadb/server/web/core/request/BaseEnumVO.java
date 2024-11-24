package org.grapheco.pandadb.server.web.core.request;

import lombok.AllArgsConstructor;
import lombok.Data;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */
@Data
@AllArgsConstructor
public class BaseEnumVO {
    // 枚举值
    private String value;

    // 描述
    private String description;
}
