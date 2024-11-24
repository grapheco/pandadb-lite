package org.grapheco.pandadb.server.web.request.file;

import cn.hutool.core.io.FileUtil;
import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.file.FileDelDTO;

import java.io.File;
import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.FileConstant.FILE_PATH;

/**
 * @author tmf
 * @description:
 * @date 2024-10-24
 */
@BaseRequest(
        uri = "/file/delete",
        method = BaseHttpType.DELETE,
        description = "单个文件删除"
)
public class FileDelRequest extends AbstractRequest<FileDelDTO, Void> {
    @Override
    public Class<FileDelDTO> getRequestDataClass() {
        return FileDelDTO.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, FileDelDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        String requestFilePath = requestBodyData.getFilePath();
        if(StrUtil.isBlank(requestFilePath)) {
            throw new ServiceException("文件夹路径不能为空");
        }

        // 获取文件
        String filePath = FILE_PATH + File.separator + requestFilePath;
        File file = new File(filePath);
        if(!file.exists()){
            return ResultData.fail("文件或文件夹不存在");
        }
        FileUtil.del(filePath);

        return ResultData.success();
    }
}
