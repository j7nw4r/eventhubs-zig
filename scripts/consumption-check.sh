#!/bin/sh
#
# The consumption check: build the package the way a consumer does.
#
# A consumer never sees this repository's build graph. It runs `zig fetch`
# on a published archive, imports one of the two public modules from the
# dependency, and builds its own program. This script proves both module
# entry points work that way, in two temporary projects created outside the
# repository tree:
#
#   1. the amqp project fetches the package, imports only
#      dependency("eventhubs", ...).module("amqp"), and builds a copy of
#      samples/amqp/send.zig;
#   2. the eventhubs project imports module("eventhubs"), builds a copy of
#      samples/eventhubs/send.zig, then runs it against the emulator.
#
# Usage: consumption-check.sh [source-url]
# Default source-url: the v1.0.0 tag archive. For a pre-tag dry run, pass
# the merged-main archive instead:
#   https://github.com/j7nw4r/eventhubs-zig/archive/refs/heads/main.tar.gz
#
# The eventhubs run needs an emulator on localhost:5672 with an `eh1` hub.
# Start it with:
#   docker compose -f docker/emulator/docker-compose.yml up -d
# EVENTHUB_CONNECTION_STRING overrides the emulator default connection
# string; the default below uses the well-known emulator key, which is not
# a credential.
#
# Why this runs in the release workflow and not in per-push CI: the check
# fetches a published archive by URL, so the tag archive only exists after
# the tag, and the eventhubs run pays for a full emulator stack. The
# per-push CI already covers the same code paths with the unit, interop,
# and emulator tiers, which build from the working tree.
#
# The secret rule: the connection string passes through the environment
# only. Nothing here prints it.

set -eu

source_url=${1:-https://github.com/j7nw4r/eventhubs-zig/archive/refs/tags/v1.0.0.tar.gz}

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

make_project() {
    # make_project <name> writes the skeleton of one scratch consumer
    # project: a minimal build.zig.zon for `zig fetch --save` to edit.
    # The scratch packages reuse the repository's own package name and
    # fingerprint, because Zig derives the required fingerprint prefix
    # from the package name hash.
    name=$1
    mkdir -p "$work/$name/src"
    cat >"$work/$name/build.zig.zon" <<EOF
.{
    .name = .eventhubs,
    .version = "0.0.0",
    .fingerprint = 0x4f8f5fc1180bc5da,
    .minimum_zig_version = "0.16.0",
    .dependencies = .{},
    .paths = .{
        "build.zig",
        "build.zig.zon",
        "src",
    },
}
EOF
}

write_build_zig() {
    # write_build_zig <project-dir> <module-name> <exe-name>
    # The build.zig wires exactly one module into the sample, which is the
    # proof that the module stands on its own.
    dir=$1
    module_name=$2
    exe_name=$3
    cat >"$dir/build.zig" <<EOF
const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const dep = b.dependency("eventhubs", .{
        .target = target,
        .optimize = optimize,
    });

    const exe = b.addExecutable(.{
        .name = "$exe_name",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "$module_name", .module = dep.module("$module_name") }},
        }),
    });
    b.installArtifact(exe);
}
EOF
}

# Project 1: the amqp module alone.
make_project amqp-consumer
write_build_zig "$work/amqp-consumer" amqp amqp-send-check
cp "$repo_root/samples/amqp/send.zig" "$work/amqp-consumer/src/main.zig"
cd "$work/amqp-consumer"
zig fetch --save "$source_url"
zig build
printf 'consumption: the amqp-only project built from %s\n' "$source_url"

# Project 2: the eventhubs module, then a run against the emulator.
make_project eventhubs-consumer
write_build_zig "$work/eventhubs-consumer" eventhubs eventhubs-send-check
cp "$repo_root/samples/eventhubs/send.zig" "$work/eventhubs-consumer/src/main.zig"
cd "$work/eventhubs-consumer"
zig fetch --save "$source_url"
zig build

# The emulator default: the local endpoint, the eh1 hub from the compose
# config, the well-known policy name, any key value (the emulator does not
# check the signature), and the emulator flag that moves the client to
# plain TCP 5672. An exported EVENTHUB_CONNECTION_STRING wins.
if [ -z "${EVENTHUB_CONNECTION_STRING:-}" ]; then
    EVENTHUB_CONNECTION_STRING='Endpoint=sb://localhost;EntityPath=eh1;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=emulator;UseDevelopmentEmulator=true'
fi
export EVENTHUB_CONNECTION_STRING
./zig-out/bin/eventhubs-send-check
printf 'consumption: the eventhubs project built and sent against the emulator\n'