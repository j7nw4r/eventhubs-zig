//! The partition-key hash for partition selection.
//!
//! A producer that sends with a partition key must place each event on the
//! same partition as every other SDK client that sends the same key. The hash
//! is the Jenkins lookup3 hash that the .NET SDK computes. The .NET
//! implementation is itself a port of the Event Hubs service code, and the
//! result must match the gateway. Do not change the arithmetic without
//! checking it against the .NET test vectors below.
//!
//! Reference port: the Rust SDK's `partition_resolver.rs` at commit 80da5a3c,
//! https://github.com/Azure/azure-sdk-for-rust/blob/80da5a3c/sdk/eventhubs/azure_messaging_eventhubs/src/producer/buffered/partition_resolver.rs
//!
//! The original:
//! https://github.com/Azure/azure-sdk-for-net/blob/main/sdk/eventhub/Azure.Messaging.EventHubs/src/Core/PartitionResolver.cs

const std = @import("std");

/// The two lookup3 hash values that the computation carries. `hash` XORs them
/// to make the final signed 16-bit value.
pub const HashPair = struct {
    /// The first lookup3 value.
    hash1: u32,
    /// The second lookup3 value.
    hash2: u32,
};

/// Reads four bytes as a little-endian u32, the byte order of the .NET
/// reference implementation.
fn le32(bytes: *const [4]u8) u32 {
    return @as(u32, bytes[0]) | (@as(u32, bytes[1]) << 8) |
        (@as(u32, bytes[2]) << 16) | (@as(u32, bytes[3]) << 24);
}

/// Computes the two lookup3 hash values for the key, starting from the given
/// seeds. The partition-key hash calls this with both seeds at 0.
///
/// Port of `compute_hash` in the Rust SDK's `partition_resolver.rs` at commit
/// 80da5a3c, which ports the .NET `PartitionResolver.ComputeHash`.
pub fn compute_hash(key: []const u8, seed1: u32, seed2: u32) HashPair {
    const len: u32 = @intCast(key.len);
    var a: u32 = 0xDEAD_BEEF +% len +% seed1;
    var b: u32 = a;
    var c: u32 = a +% seed2;

    // The full 12-byte chunks that the loop consumes. A key of 12 bytes or
    // fewer takes no loop pass and resolves in the tail below.
    const chunks: usize = if (key.len > 12) (key.len - 1) / 12 else 0;

    var offset: usize = 0;
    var i: usize = 0;
    while (i < chunks) : (i += 1) {
        const chunk = key[offset .. offset + 12];
        a = a +% le32(chunk[0..4]);
        b = b +% le32(chunk[4..8]);
        c = c +% le32(chunk[8..12]);
        offset += 12;

        a -%= c;
        a ^= std.math.rotl(u32, c, 4);
        c = c +% b;

        b -%= a;
        b ^= std.math.rotl(u32, a, 6);
        a = a +% c;

        c -%= b;
        c ^= std.math.rotl(u32, b, 8);
        b = b +% a;

        a -%= c;
        a ^= std.math.rotl(u32, c, 16);
        c = c +% b;

        b -%= a;
        b ^= std.math.rotl(u32, a, 19);
        a = a +% c;

        c -%= b;
        c ^= std.math.rotl(u32, b, 4);
        b = b +% a;
    }

    const tail = key[offset..];
    switch (tail.len) {
        0 => return .{ .hash1 = c, .hash2 = b },
        1...3 => {
            if (tail.len == 3) a +%= @as(u32, tail[2]) << 16;
            if (tail.len >= 2) a +%= @as(u32, tail[1]) << 8;
            a +%= tail[0];
        },
        4 => {
            a = a +% le32(tail[0..4]);
        },
        5...7 => {
            if (tail.len == 7) b +%= @as(u32, tail[6]) << 16;
            if (tail.len >= 6) b +%= @as(u32, tail[5]) << 8;
            b +%= tail[4];
            a = a +% le32(tail[0..4]);
        },
        8 => {
            b = b +% le32(tail[4..8]);
            a = a +% le32(tail[0..4]);
        },
        9...11 => {
            if (tail.len == 11) c +%= @as(u32, tail[10]) << 16;
            if (tail.len >= 10) c +%= @as(u32, tail[9]) << 8;
            c +%= tail[8];
            b = b +% le32(tail[4..8]);
            a = a +% le32(tail[0..4]);
        },
        12 => {
            a = a +% le32(tail[0..4]);
            b = b +% le32(tail[4..8]);
            c = c +% le32(tail[8..12]);
        },
        else => {
            // The loop above covers a 12-byte tail when the key has more than
            // 12 bytes, so a tail longer than 12 cannot reach here.
            unreachable;
        },
    }

    c ^= b;
    c -%= std.math.rotl(u32, b, 14);

    a ^= c;
    a -%= std.math.rotl(u32, c, 11);

    b ^= a;
    b -%= std.math.rotl(u32, a, 25);

    c ^= b;
    c -%= std.math.rotl(u32, b, 16);

    a ^= c;
    a -%= std.math.rotl(u32, c, 4);

    b ^= a;
    b -%= std.math.rotl(u32, a, 14);

    c ^= b;
    c -%= std.math.rotl(u32, b, 24);

    return .{ .hash1 = c, .hash2 = b };
}

/// Computes the partition-key hash for a partition key. The result is the
/// signed 16-bit value that the .NET SDK computes: the XOR of the two lookup3
/// values, read as an i16.
///
/// The value must match .NET, the other SDKs, and the Event Hubs gateway, so
/// the test vectors below pin it byte for byte.
pub fn hash(key: []const u8) i16 {
    const pair = compute_hash(key, 0, 0);
    return @bitCast(@as(u16, @truncate(pair.hash1 ^ pair.hash2)));
}

/// Maps a hash to a partition index in the range `0..partition_count`.
///
/// The rule matches the reference implementations: take the absolute value of
/// the signed remainder, so a negative hash still lands inside the range.
/// The caller must give at least one partition.
pub fn partition_index(hash_value: i16, partition_count: u32) u32 {
    std.debug.assert(partition_count > 0);
    const count: i32 = @intCast(partition_count);
    const hashed: i32 = hash_value;
    return @intCast(@abs(@rem(hashed, count)));
}

// The expected values come from the .NET test suite, as transcribed in the
// Rust SDK's partition_resolver.rs tests. The hash must agree with .NET, with
// the other SDKs, and with the Event Hubs gateway.
const vectors = .{
    .{ "7", @as(i16, -15263) },
    .{ "131", @as(i16, 30562) },
    .{ "7149583486996073602", @as(i16, 12977) },
    .{ "FWfAT", @as(i16, -22341) },
    .{ "sOdeEAsyQoEuEFPGerWO", @as(i16, -6503) },
    .{ "FAyAIctPeCgmiwLKbJcyswoHglHVjQdvtBowLACDNORsYvOcLddNJYDmhAVkbyLOrHTKLneMNcbgWVlasVywOByANjs", @as(i16, 5226) },
    .{ "1XYM6!(7(lF5wq4k4m*e$Nc!1ezLJv*1YK1Y-C^*&B$O)lq^iUkG(TNzXG;Zi#z2Og*Qq0#^*k):vXh$3,C7We7%W0meJ;b3,rQCg^J;^twXgs5E$$hWKxqp", @as(i16, 23950) },
    .{ "E(x;RRIaQcJs*P;D&jTPau-4K04oqr:lF6Z):ERpo&;9040qyV@G1_c9mgOs-8_8/10Fwa-7b7-yP!T-!IH&968)FWuI;(^g$2fN;)HJ^^yTn:", @as(i16, -29304) },
    .{ "!c*_!I@1^c", @as(i16, 15372) },
    .{ "p4*!jioeO/z-!-;w:dh", @as(i16, -3104) },
    .{ "$0cb", @as(i16, 26269) },
    .{ "-4189260826195535198", @as(i16, 453) },
};

test "the hash matches the .NET test vectors" {
    inline for (vectors) |vector| {
        const key, const expected = vector;
        try std.testing.expectEqual(expected, hash(key));
    }
}

test "a negative hash stays inside the partition range" {
    // Every key below hashes negative. The index must stay in 0..count for
    // every partition count from 1 to 32.
    var negative: usize = 0;
    var count: u32 = 1;
    while (count <= 32) : (count += 1) {
        inline for (vectors) |vector| {
            const value = vector[1];
            if (value >= 0) continue;
            negative += 1;
            const index = partition_index(value, count);
            try std.testing.expect(index < count);
        }
    }
    // Guard the guard: the suite must actually carry negative hashes.
    // Five of the twelve keys hash negative, over 32 partition counts.
    try std.testing.expectEqual(@as(usize, 160), negative);

    // The boundaries of the remainder: the largest and the smallest i16.
    // -32768 % 7 is -1, and the absolute value gives index 1.
    try std.testing.expectEqual(@as(u32, 1), partition_index(-32768, 7));
    try std.testing.expectEqual(@as(u32, 0), partition_index(32767, 7));
    try std.testing.expectEqual(@as(u32, 0), partition_index(-15263, 1));
}
