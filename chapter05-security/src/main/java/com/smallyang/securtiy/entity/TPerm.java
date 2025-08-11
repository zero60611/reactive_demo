package com.smallyang.securtiy.entity;

import lombok.Data;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;

import java.time.Instant;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 03:57
 */
@Data
@Table(name = "t_perm")
public class TPerm {
    @Id
    private Long id;

    private String value;
    private String uri;
    private String description;
    private Instant createTime;
    private Instant updateTime;


}
