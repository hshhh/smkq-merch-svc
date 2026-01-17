package com.cpit.batch.service.business.es.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.EqualsAndHashCode;

import java.time.LocalDate;
import java.time.LocalDateTime;

/**
 * 商户同步任务表
 * @author huangshihao
 */
@Data
@EqualsAndHashCode
@TableName("smkq_merch_sync_task")
public class MerchSyncTask {

    @TableId(value = "task_id", type = IdType.AUTO)
    private Long taskId;

    @TableField("task_name")
    private String taskName;

    @TableField("merch_data_date")
    private LocalDate merchDataDate;

    @TableField("target_index")
    private String targetIndex;

    @TableField("total_partitions")
    private Integer totalPartitions;

    @TableField("total_records")
    private Long totalRecords;

    @TableField("synced_records")
    private Long syncedRecords;

    @TableField("task_status")
    private Integer taskStatus;

    @TableField("start_time")
    private LocalDateTime startTime;

    @TableField("end_time")
    private LocalDateTime endTime;

    @TableField("config_json")
    private String configJson;

    @TableField("create_time")
    private LocalDateTime createTime;

    @TableField("update_time")
    private LocalDateTime updateTime;

    @TableField("task_remark")
    private String taskRemark;

    // 常量字段名，用于MyBatis查询
    public static final String F_SQL_TASK_ID = "task_id";
    public static final String F_SQL_TASK_STATUS = "task_status";
    public static final String F_SQL_START_TIME = "start_time";
    public static final String F_SQL_END_TIME = "end_time";
}