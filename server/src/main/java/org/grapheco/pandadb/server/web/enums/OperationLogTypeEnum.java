package org.grapheco.pandadb.server.web.enums;

import lombok.AllArgsConstructor;
import lombok.Getter;

/**
 * @author tmf
 * @description:
 * @date 2024-10-11
 */
@AllArgsConstructor
@Getter
public enum OperationLogTypeEnum {
    QUERY("query", "查询"),
    INSERT("insert", "查询"),
    UPDATE("update", "更新"),
    DELETE("del", "删除"),
    OTHER("other", "其他"),


    ;
    private final String value;

    private final String description;
}
