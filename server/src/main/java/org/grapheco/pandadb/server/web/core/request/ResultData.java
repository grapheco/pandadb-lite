package org.grapheco.pandadb.server.web.core.request;

import cn.hutool.core.collection.ListUtil;
import io.netty.handler.codec.http.HttpResponseStatus;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * @description: 统一返回对象
 * @author tmf
 * @Date 2024-09-23
 */
@Data
@AllArgsConstructor
@NoArgsConstructor
public class ResultData<T> {
    private Boolean success;

    private Integer code;

    private T response;

    private String errorMessage;

    private BasePage page;

    public static  <T> ResultData<T> success(T response) {
        return new ResultData<>(
                true,
                HttpResponseStatus.OK.code(),
                response,
                null,
                null
        );
    }

    public static <T> ResultData<T> success() {
        return new ResultData<>(
                true,
                HttpResponseStatus.OK.code(),
                null,
                null,
                null
        );
    }

    public static <T> ResultData<T> success(T response,String successMessage) {
        return new ResultData<>(
                true,
                HttpResponseStatus.OK.code(),
                null,
                successMessage,
                null
        );
    }
    public static  <T> ResultData<T> fail(String errorMessage) {
        return new ResultData<>(
                false,
                HttpResponseStatus.BAD_REQUEST.code(),
                null,
                errorMessage,
                null
        );
    }

    public static  <T> ResultData<T> fail(String errorMessage, HttpResponseStatus code) {
        return new ResultData<>(
                false,
                code.code(),
                null,
                errorMessage,
                null
        );
    }

    public static <T> ResultData<T> fail(String errorMessage, T response) {
        return new ResultData<>(
                false,
                HttpResponseStatus.BAD_REQUEST.code(),
                response,
                errorMessage,
                null
        );
    }

    public static  <T> ResultData<List<T>> successPage(List<T> response, int pageSize, int currentPage) {
        if(response == null || response.isEmpty()) {
            BasePage page = new BasePage();
            page.setCurrentPage(currentPage);
            page.setPageSize(pageSize);
            page.setTotalPage(1);
            page.setTotalRow(0);

            return new ResultData<>(
                    true,
                    HttpResponseStatus.OK.code(),
                    ListUtil.empty(),
                    null,
                    page
            );
        }

        // 封装分页信息
        BasePage page = new BasePage();
        page.setCurrentPage(currentPage);
        page.setPageSize(pageSize);

        int totalPage = 0;
        if(!response.isEmpty()){
            totalPage = response.size() % pageSize == 0 ? response.size() / pageSize : response.size() / pageSize + 1;
        }

        page.setTotalPage(totalPage);
        page.setTotalRow(response.size());

        int fromIndex = (currentPage - 1) * pageSize;
        if(fromIndex >= response.size()) {
            return new ResultData<>(
                    true,
                    HttpResponseStatus.OK.code(),
                    ListUtil.empty(),
                    null,
                    page
            );
        }

        int toIndex = Math.min(fromIndex + pageSize, response.size());
        return new ResultData<>(
                true,
                HttpResponseStatus.OK.code(),
                response.subList(fromIndex, toIndex),
                null,
                page
        );

    }

}
