package com.smallyang.lambda;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 上午 09:22
 */

import java.util.ArrayList;
import java.util.Collections;
import java.util.UUID;
import java.util.function.*;

public class Lambda {

    public static void main(String[] args) {
        //聲明一個函數
        BiConsumer<String, String> consumer = (a, b) -> {
            System.out.println("哈哈：" + a + "；呵呵：" + b);
        };
        consumer.accept("1", "2");

        BiConsumer<Integer, Integer> sumMethod = (a, b) -> System.out.println("兩個樹相加等於 ：" + a + b);
        sumMethod.accept(1, 3);
        //聲明一個函數
        Function<String, Integer> function = (String x) -> Integer.parseInt(x);
        System.out.println(function.apply("2"));


        Supplier<String> supplier = () -> UUID.randomUUID().toString();
        String s = supplier.get();
        System.out.println(s);

        BiFunction<String, Integer, Long> biFunction = (a, b) -> 888L;

        Predicate<Integer> even = (t) -> t % 2 == 0;

//        even.test()//正向判斷 偶數
//        even.negate().test(2) //反向判斷  非偶數
        System.out.println(even.negate().test(2));


    }

    public static void bbbbb(String[] args) {
        var names = new ArrayList<String>();
        names.add("Alice");
        names.add("Bob");
        names.add("Charlie");
        names.add("David");

        //比較器
//        Collections.sort(names, new Comparator<String>() {
//            @Override
//            public int compare(String o1, String o2) {
//                return o2.compareTo(o1);
//            }
//        });

        //直接寫函數式接口就方便   (o1,o2)->o1.compareTo(o2)
//        Collections.sort(names,(o1,o2)->o1.compareTo(o2));
        System.out.println(names);


        // 類::方法； 引用類中的實例方法； 忽略lambda的完整寫法
        Collections.sort(names, String::compareTo);
        System.out.println(names);

        new Thread(
                new Runnable() {
                    @Override
                    public void run() {
                        System.out.println("哈哈啊");
                    }
                }
        ).start();

        Runnable runnable = () -> System.out.println("aaa");

        new Thread(runnable).start();

        //最佳實戰：
        //1、以後調用某個方法傳入參數，這個參數實例是一個接口對象，且只定義了一個方法，就直接用lambda簡化寫法
    }


    /**
     * lambda簡化函數式接口實例創建
     *
     * @param args
     */
    public static void aaaa(String[] args) {

        //1、自己創建實現類對象
        MyInterface myInterface = new MyInterfaceImpl();
        System.out.println(myInterface.sum(1, 2));

        //2、創建匿名實現類
        MyInterface myInterface1 = new MyInterface() {
            @Override
            public int sum(int i, int j) {
                return i * i + j * j;
            }
        };
//        System.out.println(myInterface1.sum(2, 3));
        //冗余寫法

        //3、lambda表達式:語法糖  參數列表  + 箭頭 + 方法體
        MyInterface myInterface2 = (x, y) -> {
            return x * x + y * y;
        };
        System.out.println(myInterface2.sum(2, 3));


        //參數位置最少情況
        MyHaha myHaha = () -> {
            return 1;
        };

        MyHehe myHehe = y -> {
            return y * y;
        };


        MyHehe hehe2 = y -> y - 1;

        //完整寫法如上：
        //簡化寫法：
        //1)、參數類型可以不寫，只寫(參數名)，參數變量名隨意定義;
        //    參數表最少可以只有一個 ()，或者只有一個參數名；
        //2、方法體如果只有一句話，{} 可以省略
        MyHehe hehe3 = y -> y + 1;
        System.out.println(hehe3.hehe(7));
        //以上Lambda表達式簡化了實例的創建。

        //總結：
        // 1、Lambda表達式： (參數表) -> {方法體}
        // 2、分辨出你的接口是否函數式接口。 函數式接口就可以lambda簡化
    }
}

//函數式接口；只要是函數式接口就可以用Lambda表達式簡化
//函數式接口： 接口中 有 且 只有一個 未實現的方法，這個接口就叫函數式接口
interface MyInterface {
    int sum(int i, int j);
}

//1、自己寫實現類
class MyInterfaceImpl implements MyInterface {
    @Override
    public int sum(int i, int j) {
        return i + j;
    }
}

interface MyHaha {
    int haha();

    default int heihei() {
        return 2;
    }//默認實現
}

interface My666 {
    void aaa(int i, int j, int k);
}

// 如果做大數據，各種流式處理，如果每一種算法都去定義一些類，算法很多會無限增長類，.
// 有函數式接口那就每一種業務就去定義他的函數式計算就行了。
@FunctionalInterface //檢查注解，幫我們快速檢查我們寫的接口是否符合函數式接口，僅有一個方法就不會噴錯，有其他方法那就不會通過
interface MyHehe {
    int hehe(int i);
}
