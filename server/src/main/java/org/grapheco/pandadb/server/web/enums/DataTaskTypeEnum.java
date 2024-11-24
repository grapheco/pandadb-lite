package org.grapheco.pandadb.server.web.enums;

import lombok.AllArgsConstructor;
import lombok.Getter;

/**
 * @author tmf
 * @description:
 * @date 2024-09-25
 */

@AllArgsConstructor
@Getter
public enum DataTaskTypeEnum {
    FULL(0, "全量"),
    INCREMENTAL(1, "增量");

    private final Integer type;
    private final String desc;
}
