const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const tls = b.option(Tls, "tls", "TLS: none (default), native (ztls's own engine) or libssl (ztls on AWS-LC's libssl)") orelse .none;

    // With none, ztls has the same API, but connecting with TLS fails with
    // error.TlsNotEnabled, and AWS-LC isn't fetched or built.
    const ztls = b.dependency("ztls", .{
        .target = target,
        .optimize = optimize,
        .impl = tls,
    });

    // Library module
    const mod = b.addModule("redis", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
    });
    mod.addImport("ztls", ztls.module("ztls"));

    // Examples
    const examples_step = b.step("examples", "Build all examples");

    const example = b.addExecutable(.{
        .name = "basic-example",
        .root_module = b.createModule(.{
            .root_source_file = b.path("examples/basic.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    example.root_module.addImport("redis", mod);

    const install = b.addInstallArtifact(example, .{});
    examples_step.dependOn(&install.step);
    b.getInstallStep().dependOn(&install.step);

    // Run example
    const run_step = b.step("run", "Run the basic example");
    const run_cmd = b.addRunArtifact(example);
    run_step.dependOn(&run_cmd.step);

    // Tests
    const mod_tests = b.addTest(.{
        .root_module = mod,
        .test_runner = .{ .path = b.path("test_runner.zig"), .mode = .simple },
    });
    const run_mod_tests = b.addRunArtifact(mod_tests);

    const test_step = b.step("test", "Run tests");
    test_step.dependOn(&run_mod_tests.step);
}

const Tls = enum { none, native, libssl };
