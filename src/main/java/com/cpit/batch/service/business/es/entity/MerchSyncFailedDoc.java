package com.cpit.batch.service.business.es.entity;


import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.EqualsAndHashCode;

import java.time.LocalDateTime;

/**
 * 商户同步 ES 重试表
 * @author huangshihao
 */
@Data
@EqualsAndHashCode
@TableName("smkq_merch_sync_failed_doc")
public class MerchSyncFailedDoc {

    @TableId(value = "id", type= IdType.AUTO)
    private Long id;

    @TableField("merch_no")
    private String merchNo;

    /**
     * 需要写入的索引
     */
    @TableField("index_name")
    private String indexName;

    /**
     * 重试状态：0-待重试 1-成功 2-死信
     */
    @TableField("retry_status")
    private Integer retryStatus;

    @TableField("attempts")
    private int attempts;

    @TableField("error_message")
    private String errorMessage;

    @TableField("last_updated")
    private LocalDateTime lastUpdated;

    @TableField("next_retry_time")
    private LocalDateTime nextRetryTime;
}
