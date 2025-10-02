package com.smallyang.securtiy.config;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.security.reactive.PathRequest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.security.authentication.UserDetailsRepositoryReactiveAuthenticationManager;
import org.springframework.security.config.annotation.method.configuration.EnableReactiveMethodSecurity;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.core.userdetails.ReactiveUserDetailsService;
import org.springframework.security.crypto.factory.PasswordEncoderFactories;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.web.server.SecurityWebFilterChain;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 03:51
 */
@Configuration
@EnableReactiveMethodSecurity //開啟響應式 的 基於方法級別的權限控制
public class AppSecurityConfiguration {
    @Autowired
    ReactiveUserDetailsService appReactiveUserDetailsService;

    @Bean
    SecurityWebFilterChain springSecurityFilterChain(ServerHttpSecurity http) {// 預設已經有在ServerHttpSecurityConfiguration配置好，這邊給他傳進來
        //1、定義哪些請求需要認證，哪些不需要
        http.authorizeExchange(authorize -> {
            //1.1、允許所有人都訪問靜態資源；
            authorize.matchers(PathRequest.toStaticResources()
                    .atCommonLocations()).permitAll();


            //1.2、剩下的所有請求都需要認證（登錄）
            authorize.anyExchange().authenticated();
        });

        //2、開啟默認的表單登錄
        http.formLogin(formLoginSpec -> {
//            formLoginSpec.loginPage("/haha");
        });

        //3、安全控制: 不禁用的話每一個post表單會加一個令牌
        http.csrf(csrfSpec -> {
            csrfSpec.disable();
        });

        // 目前認證： 用戶名 是 user  密碼是默認生成。
        // 期望認證： 去數據庫查用戶名和密碼

        //4、配置 認證規則： 如何去數據庫中查詢到用戶;
        // Sprinbg Security 底層使用 ReactiveAuthenticationManager 去查詢用戶信息
        // ReactiveAuthenticationManager 有一個實現是
        //   UserDetailsRepositoryReactiveAuthenticationManager： 用戶信息去數據庫中查
        //   UDRespAM 需要  ReactiveUserDetailsService：
        // 我們只需要自己寫一個 ReactiveUserDetailsService： 響應式的用戶詳情查詢服務
        http.authenticationManager(
                new UserDetailsRepositoryReactiveAuthenticationManager(
                        appReactiveUserDetailsService)
        );



//        http.addFilterAt()





        //構建出安全配置
        return http.build();
    }


    @Primary
    @Bean
    PasswordEncoder passwordEncoder(){

        PasswordEncoder encoder = PasswordEncoderFactories.createDelegatingPasswordEncoder();
        return encoder;
    }
}