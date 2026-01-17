package com.cpit.batch.service.business.es.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.EqualsAndHashCode;

import java.time.LocalDateTime;

/**
 * 任务分区检查点表
 * @author huangshihao
 */
@Data
@EqualsAndHashCode
@TableName("smkq_merch_sync_part_checkpoint")
public class MerchSyncPartCheckpoint {

    @TableId(value = "checkpoint_id", type = IdType.AUTO)
    private Long checkpointId;

    @TableField("task_id")
    private Long taskId;

    @TableField("partition_id")
    private Integer partitionId;

    @TableField("last_id")
    private Long lastId;

    @TableField("success_records")
    private Long successRecords;

    @TableField("fail_records")
    private Long failRecords;

    @TableField("remark_message")
    private String remarkMessage;

    @TableField("create_time")
    private LocalDateTime createTime;

    @TableField("update_time")
    private LocalDateTime updateTime;

    // 常量字段名，用于MyBatis查询
    public static final String F_SQL_TASK_ID = "task_id";
    public static final String F_SQL_PARTITION_ID = "partition_id";
    public static final String F_SQL_LAST_ID = "last_id";
}