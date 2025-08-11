package com.smallyang.lambda;

import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 上午 11:29
 */
public class FunctionDemo {
    public static void main(String[] args) {
        //1、定義數據提供者函數
        Supplier<String> supplier = () -> "47";
        //2、斷言：驗證是否一個數字
        Predicate<String> isNumber = str -> str.matches("-?\\d+(\\.\\d+)?");
        //3、轉換器：把字符串變成數字  類::實例方法（靜態方法）
        Function<String, Integer> change = Integer::parseInt;
        //4、消費者：打印數字
        Consumer<Integer> consumer = integer -> {
            if (integer % 2 == 0) {
                System.out.println("偶數：" + integer);
            } else {
                System.out.println("奇數：" + integer);
            }
        };

        //串在一起，實現判斷42這個字符串是奇數還是偶數
        mymethod(supplier, isNumber, change, consumer);


//        System.out.println(supplier.get());
//        System.out.println(isNumber.test("777a"));


        mymethod(() -> "777a",
                str -> str.matches("-?\\d+(\\.\\d+)?"),
                Integer::parseInt,
                System.out::println);
    }

    private static void mymethod(Supplier<String> supplier,
                                 Predicate<String> isNumber,
                                 Function<String, Integer> change,
                                 Consumer<Integer> consumer) {
        if (isNumber.test(supplier.get())) {
            //說明是一個數字
            consumer.accept(change.apply(supplier.get()));
        } else {
            //說明不是一個數字
            System.out.println("非法的數字");
        }
    }
}
