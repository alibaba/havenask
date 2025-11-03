package com.alibaba.search.swift;

/**
 * Created by sdd on 17-3-16.
 */
public class SwiftTestConf {
    public static String zkPath = configValue("SWIFT_TEST_ZK_PATH");
    public static String zkPathHttp = configValue("SWIFT_TEST_HTTP_PATH");

    private static String configValue(String name) {
        String path = System.getenv(name);
        return path == null || path.trim().isEmpty() ? "" : "zkPath=" + path.trim();
    }

    static String requirePath(String name) {
        String path = System.getenv(name);
        org.junit.Assume.assumeTrue("Set " + name + " to an isolated Swift test cluster",
                path != null && !path.trim().isEmpty());
        return path.trim();
    }
    public static String logPath = "logConfigFile=./src/main/resources/linux-x86-64/swift_alog.conf";
    public static String otherConf = "useFollowerAdmin=true";

    public static String getSwiftConfig() {
        org.junit.Assume.assumeTrue("Set SWIFT_TEST_ZK_PATH to an isolated Swift test cluster",
                zkPath != null && !zkPath.isEmpty());
        return zkPath +";" +logPath +";"+otherConf;
    }

}
