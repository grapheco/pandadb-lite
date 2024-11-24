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
public enum TimePeriodTypeEnum {
    NEAR_TEN_MINUTES("0", "最近10分钟"),
    NEAR_HALF_HOUR("1", "最近半小时"),
    NEAR_ONE_HOUR("2", "最近1小时"),
    ;
    private final String value;

    private final String description;
}
