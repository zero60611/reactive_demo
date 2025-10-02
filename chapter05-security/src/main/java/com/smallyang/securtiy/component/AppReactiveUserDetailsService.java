package com.smallyang.securtiy.component;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.security.core.userdetails.ReactiveUserDetailsService;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 03:47
 */
@Component  // 來定義如何去數據庫中按照用戶名查用戶
public class AppReactiveUserDetailsService implements ReactiveUserDetailsService {
    @Autowired
    DatabaseClient databaseClient;

    // 自定義如何按照用戶名去數據庫查詢用戶信息
    @Autowired
    PasswordEncoder passwordEncoder;
    @Override
    public Mono<UserDetails> findByUsername(String username) {


//        PasswordEncoder encoder = PasswordEncoderFactories.createDelegatingPasswordEncoder();
        //從數據庫查詢用戶、角色、權限所有數據的邏輯
        Mono<UserDetails> userDetailsMono = databaseClient.sql(
                    "select u.*,r.id rid,r.name,r.value,pm.id pid,pm.value pvalue,pm.description " +
                    "from t_user u " +
                    "left join t_user_role ur on ur.user_id=u.id " +
                    "left join t_roles r on r.id = ur.role_id " +
                    "left join t_role_perm rp on rp.role_id=r.id " +
                    "left join t_perm pm on rp.perm_id=pm.id " +
                    "where u.username = ? limit 1")
                .bind(0, username)
                .fetch()
                // 或bufferUntilChanged 作者因為時間不構沒辦法好好封裝，所以只撈limit 1 數據
                .one()// all()
                .map(map -> {
                    UserDetails details = User.builder()
                            .username(username)
                            .password(map.get("password").toString())
                            //自動調用密碼加密器把前端傳來的明文 encode
//                            .passwordEncoder(str-> passwordEncoder.encode(str)) //為啥？？？
                            //權限
//                            .authorities(new SimpleGrantedAuthority("ROLE_delete")) //默認不成功
                            .roles("admin", "sale","haha","delete") //ROLE成功
                            .build();

                    //角色和權限都被封裝成 SimpleGrantedAuthority
                    // 角色有 ROLE_ 前綴， 權限沒有
                    // hasRole：hasAuthority
                    return details;
                });

        return userDetailsMono;
    }
}
