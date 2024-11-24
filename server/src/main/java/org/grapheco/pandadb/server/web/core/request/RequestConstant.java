package org.grapheco.pandadb.server.web.core.request;

/**
 * @description: 请求常量
 * @author tmf
 * @Date 2024-09-23
 */
public class RequestConstant {
    // 扫描包路径
    public static final String REQUEST_PACKAGE_PATH = "org.grapheco.pandadb.server.web.request";

    public static final String QUERY_ID = "queryId";

    public static final String PAGE_SIZE = "pageSize";

    public static final String CURRENT_PAGE = "currentPage";

    public static final Integer MIN_PAGE_SIZE = 1;

    public static final Integer MIN_CURRENT_PAGE = 1;

    public static final String USER_NAME_HEADER = "userName";

    public static final boolean HANDLE_CORS = true;
}
