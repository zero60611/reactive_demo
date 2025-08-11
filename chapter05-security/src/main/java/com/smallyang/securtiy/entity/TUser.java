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
 * @date 2025/6/23 下午 04:00
 */
@Data
@Table(name = "t_user")
public class TUser {
    @Id
    private Long id;
    private String username;
    private String password;
    private String email;
    private String phone;

    private Instant createTime;

    private Instant updateTime;


}
