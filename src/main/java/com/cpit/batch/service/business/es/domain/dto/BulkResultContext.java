package com.cpit.batch.service.business.es.domain.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * 批量处理结果上下文
 * @author huangshihao
 */
@Data
@AllArgsConstructor
public class BulkResultContext {

    // 任务 id
    private final long taskId;

    // 分区 id
    private final int partitionId;

    // 分区这一批次最后一条数据的游标
    private final Long lastDbId;

    // 成功的商户号列表
    private final List<String> successNos;

    // 失败的商户号列表 及 错误信息
    private final List<FailedItem> failedItems;

    // 全局错误
    private final String globalErrorMessage;
}
