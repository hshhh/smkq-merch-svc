package com.cpit.batch.service.business.es.domain.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@AllArgsConstructor
public class BulkResultContext {
    private final long taskId;
    private final int partitionId;
    // 分区这一批次最后一条数据的游标
    private final Long lastDbId;

    private final List<String> successNos;
    private final List<FailedItem> failedItems;

    // 全局错误
    private final String globalErrorMessage;
}
