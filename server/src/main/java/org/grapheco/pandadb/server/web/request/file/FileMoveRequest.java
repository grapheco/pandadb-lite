package org.grapheco.pandadb.server.web.request.file;

import cn.hutool.core.io.FileUtil;
import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.file.FileMoveDTO;

import java.io.File;
import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.FileConstant.FILE_PATH;

/**
 * @author tmf
 * @description:
 * @date 2024-10-25
 */
@BaseRequest(
        uri = "/file/move",
        method = BaseHttpType.POST,
        description = "文件/文件夹移动"
)
public class FileMoveRequest extends AbstractRequest<FileMoveDTO, Void> {
    @Override
    public Class<FileMoveDTO> getRequestDataClass() {
        return FileMoveDTO.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, FileMoveDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        String requestNew = requestBodyData.getNewFilePath();
        String requestOld = requestBodyData.getOldFilePath();

        if(StrUtil.isBlank(requestNew) || StrUtil.isBlank(requestOld)) {
            throw new ServiceException("路径不能为空");
        }

        // 相同路径不做处理
        if(requestNew.equals(requestOld)) {
            return ResultData.success();
        }

        String oldFilePath = FILE_PATH + File.separator + requestOld;
        String newFilePath = FILE_PATH + File.separator + requestNew;
        File oldFile = new File(oldFilePath);

        // 最外层
        if(oldFile.isFile() && !requestNew.contains("/")){
            throw new ServiceException("禁止将文件移动到最外层");
        }

        if(!oldFile.exists()) {
            throw new ServiceException("文件或文件夹不存在");
        }

        File newFile = new File(newFilePath);
        if(newFile.exists()) {
           throw new ServiceException("目标路径已存在相同名文件或文件夹");
        }

        // 移动
        try {
            FileUtil.move(oldFile, newFile, false);
        }catch (Exception e){
            e.printStackTrace();
            throw new ServiceException("移动失败");
        }

        return ResultData.success();
    }
}
