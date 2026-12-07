load("@rules_java//java:java_test.bzl", "java_test")

java_test(
    name = "tests",
    size = "small",
    srcs = glob(["*Test.java"]),
    test_class = "build.buildfarm.AllTests",
    deps = [
        "//src/main/java/build/buildfarm/metrics/prometheus",
        "//src/test/java/build/buildfarm:test_runner",
        "@buildfarm_maven//:com_google_truth_truth",
        "@buildfarm_maven//:io_prometheus_simpleclient",
    ],
)
