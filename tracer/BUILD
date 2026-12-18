load("@contrib_rules_jvm//java:defs.bzl", "java_library")

java_library(
    name = "tracer",
    srcs = glob(["src/main/**/*.java"]),
    visibility = ["//visibility:public"],
    deps = [
        "//bom:lombok",
        "@java_contribs_stable//:javax_annotation_javax_annotation_api",
    ],
)
