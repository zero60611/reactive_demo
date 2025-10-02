package com.smallyang.r2dbc.entity;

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
 * @date 2025/6/23 下午 02:58
 */
@Table("t_book")
@Data
public class TBook {

    @Id
    private Long id;
    private String title;
    private Long authorId;
    private Instant publishTime; //響應式中日期的映射用 Instant 或者 LocalXxx，不能用Date


//    private TAuthor author; //每本書有唯一作者；

}
