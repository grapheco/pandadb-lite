package org.grapheco.pandadb.server.web.core.request;

import lombok.Data;

/**
 * @author tmf
 * @description:
 * @date 2024-09-25
 */
@Data
public class BasePage {
    /**
     * 分页大小
     */
    private int pageSize;

    /**
     * 当前页
     */
    private int currentPage;

    /**
     * 总行数
     */
    private int totalRow;

    /**
     * 总页数
     */
    private int totalPage;
}
