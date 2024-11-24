package org.grapheco.pandadb.server.web.request.file;

import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.file.FileUploadDTO;

import java.io.BufferedOutputStream;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Base64;
import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.FileConstant.*;

/**
 * @author tmf
 * @description:
 * @date 2024-10-17
 */
@BaseRequest(
        uri = "/file/upload",
        method = BaseHttpType.POST,
        description = "单个文件上传",
        recordOperationLog = false
)
public class FileUploadRequest extends AbstractRequest<FileUploadDTO, Void> {
    @Override
    public Class<FileUploadDTO> getRequestDataClass() {
        return FileUploadDTO.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, FileUploadDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        final String fileData = requestBodyData.getFileData();
        final String filePath = requestBodyData.getFilePath();

        if(StrUtil.isBlank(filePath)){
            throw new ServiceException("路径不能为空");
        }

        if (filePath.split("/").length > MAX_DEPTH) {
            throw new ServiceException("新建失败，超过文件夹最大深度");
        }

        // 上传文件夹
        if(StrUtil.isBlank(fileData)) {
            uploadFolder(filePath);
        }
        // 上传文件
        else {
            if(!filePath.contains("/")){
                throw new ServiceException("最外层不允许上传文件");
            }

            // 限制上传文件类型
            if(OPEN_FILE_TYPE_FILTER){
                String fileType = filePath.substring(filePath.lastIndexOf('.') + 1);
                if(!WHITE_FILE_TYPE_SET.contains(fileType)){
                    throw new ServiceException("该文件类型不允许上传");
                }
            }

            uploadFile(fileData, filePath);
        }

        return ResultData.success();
    }

    private void uploadFile(String fileData, String filePath){
        // 解析文件数据
        String[] split = fileData.split(",");
        String base64Data = split[1];
        byte[] decodedBytes = Base64.getDecoder().decode(base64Data);

        // 解析文件路径
        String path = filePath.substring(0, filePath.lastIndexOf("/"));
        String outputFilePath = FILE_PATH + File.separator + path;
        final File file = new File(outputFilePath);
        if(!file.exists()){
            file.mkdirs();
        }
        outputFilePath = FILE_PATH + File.separator + filePath;

        // 上传
        try(BufferedOutputStream bof = new BufferedOutputStream(Files.newOutputStream(Paths.get(outputFilePath)))){
            bof.write(decodedBytes);
        }catch (Exception e){
            e.printStackTrace();
            throw new ServiceException("上传文件失败");
        }
    }

    private void uploadFolder(String filePath){
        if(StrUtil.isBlank(filePath)) {
            throw new ServiceException("文件夹路径不能为空");
        }

        String path = FILE_PATH + File.separator + filePath;
        File file = new File(path);
        if(!file.exists()){
            file.mkdirs();
        }
    }

}
