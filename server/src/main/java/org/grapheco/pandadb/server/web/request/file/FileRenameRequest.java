package org.grapheco.pandadb.server.web.request.file;

import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.file.FileRenameDTO;

import java.io.File;
import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.FileConstant.FILE_PATH;

/**
 * @author tmf
 * @description:
 * @date 2024-10-25
 */
@BaseRequest(
        uri = "/file/rename",
        method = BaseHttpType.POST,
        description = "文件/文件夹重命名"
)
public class FileRenameRequest extends AbstractRequest<FileRenameDTO, Void> {
    @Override
    public Class<FileRenameDTO> getRequestDataClass() {
        return FileRenameDTO.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, FileRenameDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        final String requestOld = requestBodyData.getOldFilePath();
        final String requestNew = requestBodyData.getNewFilePath();

        if(StrUtil.isBlank(requestNew) || StrUtil.isBlank(requestOld)) {
            throw new ServiceException("路径不能为空");
        }

        if(requestOld.contains("/") && requestNew.contains("/")) {
            if (!requestOld.substring(0, requestOld.lastIndexOf("/"))
                    .equals(requestNew.substring(0, requestNew.lastIndexOf("/")))) {
                throw new ServiceException("路径不一致");
            }
        }

        final String newFilePath = FILE_PATH + File.separator + requestNew;
        final String oldFilePath = FILE_PATH + File.separator + requestOld;

        File file = new File(oldFilePath);
        if(!file.exists()) {
            throw new ServiceException("文件或文件夹不存在");
        }

        file.renameTo(new File(newFilePath));
        return ResultData.success();
    }
}
