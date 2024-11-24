package org.grapheco.pandadb.server.web.request.runlog;

import cn.hutool.core.collection.ListUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.PandaInstanceContext;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.test.TestUtils;
import org.grapheco.pandadb.server.web.core.request.*;

import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * @author tmf
 * @description:
 * @date 2024-09-29
 */
@BaseRequest(
        uri = "/runLog",
        method = BaseHttpType.POST,
        description = "获取运行日志"
)
public class GetRunLogRequest extends AbstractRequest<BaseKeyDTO, List<Map<String, String>>> {
    private static final String REGEX = "^([A-Za-z]+) \\[(\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2},\\d{3,6})\\] \\((.*?)\\) - (.*?)$";

    private static final String FILE_PATH = PandaInstanceContext.getPandaHome() + "/logs/pandadb.log";

    private static final Pattern PATTERN = Pattern.compile(REGEX);

    private static final Integer DEFAULT_MAX_LOG_ITEM_LENGTH = 20;

    @Override
    public Class<BaseKeyDTO> getRequestDataClass() {
        return BaseKeyDTO.class;
    }

    @Override
    public ResultData<List<Map<String, String>>> businessHandle(Map<String, String> requestRowData, BaseKeyDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        List<Map<String, String>> result = new ArrayList<>();
        int maxLogItemLength = DEFAULT_MAX_LOG_ITEM_LENGTH;

        // 处理分页
        final int pageSize = Optional.ofNullable(page).map(BasePage::getPageSize).orElse(DEFAULT_MAX_LOG_ITEM_LENGTH);
        final int currentPage = Optional.ofNullable(page).map(BasePage::getCurrentPage).orElse(0);
        if(isPage){
            maxLogItemLength = pageSize * currentPage;
        }


        try (RandomAccessFile rf = new RandomAccessFile(FILE_PATH, "r")){
            long totalLength = rf.length();
            long nextIndex = totalLength - 1;
            int readChar = -1;
            Stack<String> stack = new Stack<>();
            rf.seek(nextIndex);

            // 找到最后一个有效字符作为开始
            while(true){
                readChar = rf.read();
                nextIndex--;
                rf.seek(nextIndex);

                if(readChar != '\n'){
                    nextIndex++;
                    rf.seek(nextIndex);
                    break;
                }
            }

            while(nextIndex >= 0 && result.size() < maxLogItemLength){
                readChar = rf.read();

                // 处理当前行
                if(readChar == '\n'){
                    handleLine(new String(rf.readLine().getBytes(StandardCharsets.ISO_8859_1), StandardCharsets.UTF_8), stack, result);
                }

                rf.seek(nextIndex);

                //处理最后一行
                if(nextIndex == 0){
                    handleLine(new String(rf.readLine().getBytes(StandardCharsets.ISO_8859_1), StandardCharsets.UTF_8), stack, result);
                }

                nextIndex--;
            }
        }catch (Exception e){
            e.printStackTrace();
            throw new RuntimeException("解析日志文件失败");
        }

        if(!isPage){
            return ResultData.success(result);
        }

        // 截取部分
        int fromIndex = (currentPage - 1) * pageSize;
        if (fromIndex >= result.size()) {
            return ResultData.success(ListUtil.empty());
        }

        int toIndex = Math.min(fromIndex + pageSize, result.size());
        return ResultData.success(result.subList(fromIndex, toIndex));
    }

    private static void handleLine(String readLine, Stack<String> stack, List<Map<String, String>> result){
        Matcher matcher = PATTERN.matcher(readLine);

        // 先放入栈
        stack.push(readLine);

        // 符合条件则处理栈内数据
        if (matcher.matches()) {
            result.add(handleQueue(stack));
        }
    }

    private static Map<String, String> handleQueue(Stack<String> queue) {
        StringBuilder buffer = new StringBuilder();
        Map<String, String> result = new HashMap<>();

        // 处理第一条信息
        String firstItem = queue.pop();
        Matcher matcher = PATTERN.matcher(firstItem);
        if(matcher.matches()) {
            result.put("level", matcher.group(1));
            result.put("timestamp", matcher.group(2));
            result.put("clazz", matcher.group(3));
            buffer.append(matcher.group(4));
        }

        // 其余log信息
        while (!queue.isEmpty()) {
            buffer.append("\n").append(queue.pop());
        }

        result.put("content", buffer.toString());

        return result;
    }
}
