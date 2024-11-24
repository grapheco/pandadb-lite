package org.grapheco.pandadb.server.web.request.file;

import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.file.FileDownloadDTO;

import java.io.File;
import java.nio.file.Files;
import java.util.Base64;
import java.util.Map;
import java.util.Optional;

import static org.grapheco.pandadb.server.web.constant.FileConstant.CONTENT_TYPE;
import static org.grapheco.pandadb.server.web.constant.FileConstant.FILE_PATH;

/**
 * @author tmf
 * @description:
 * @date 2024-10-17
 */
@BaseRequest(
        uri = "/file/download",
        method = BaseHttpType.POST,
        description = "单个文件下载"
)
public class FileDownloadRequest extends AbstractRequest<FileDownloadDTO, String> {
    @Override
    public Class<FileDownloadDTO> getRequestDataClass() {
        return FileDownloadDTO.class;
    }

    @Override
    public ResultData<String> businessHandle(Map<String, String> requestRowData, FileDownloadDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        // 获取文件
        File file = new File(FILE_PATH + File.separator + requestBodyData.getFilePath());
        if(!file.exists() || file.isDirectory()) {
            return ResultData.fail("文件不存在");
        }

        try {
            // 获取文件Base64
            String result =
                    "data:" +
                    getContentType(file.getName()) +
                    ";base64," +
                    Base64.getEncoder().encodeToString(Files.readAllBytes(file.toPath()));

            return ResultData.success(result);
        }catch (Exception e){
            e.printStackTrace();
            return ResultData.fail("文件下载失败");
        }
    }

    private String getContentType(String fileName){
        String extension = fileName.substring(fileName.lastIndexOf('.') + 1).toLowerCase();

        return Optional.ofNullable(CONTENT_TYPE.get(extension))
                .orElse("application/octet-stream");
    }
}
