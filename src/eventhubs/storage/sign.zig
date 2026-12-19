//! The SharedKey canonicalized-request signer of the blob storage client.
//!
//! Azure Blob Storage authenticates a SharedKey request with an
//! `Authorization: SharedKey {account}:{signature}` header, where the
//! signature is the base64 HMAC-SHA256 of a canonical string over the raw
//! account key bytes (the base64 account key decoded). The canonical string
//! has the shape the storage service documents and the Python and C++ SDKs
//! of `azure-sdk-for-python` (`_shared/authentication.py`) and
//! `azure-sdk-for-cpp` (`shared_key_policy.cpp`) implement:
//!
//! ```text
//! VERB + "\n" +
//! Content-Encoding + "\n" +
//! Content-Language + "\n" +
//! Content-Length + "\n" +
//! Content-MD5 + "\n" +
//! Content-Type + "\n" +
//! Date + "\n" +
//! If-Modified-Since + "\n" +
//! If-Match + "\n" +
//! If-None-Match + "\n" +
//! If-Unmodified-Since + "\n" +
//! Range + "\n" +
//! canonicalized-headers +
//! canonicalized-resource +
//! canonicalized-query
//! ```
//!
//! The rules the two reference SDKs pin, this module follows:
//!
//! - A standard header that is absent contributes an empty line. A
//!   `Content-Length` of `0` contributes an empty line too: an empty body
//!   signs as empty, which is what the service expects for the bodiless PUT
//!   of the blob client.
//! - The canonicalized headers are the `x-ms-*` headers with lowercased
//!   names, sorted in the culture-aware order the service uses, each as
//!   `name:value` plus a newline. The sort is the .NET culture-aware
//!   comparison the reference SDKs imitate with weight tables; for the
//!   lowercased ASCII header names it differs from a byte sort on hyphen
//!   and digit names, and the golden tests below pin the divergence.
//! - The canonicalized resource is the resource path with the account name
//!   prefixed, exactly as the caller spells it, with no trailing newline
//!   when no query parameters follow.
//! - The canonicalized query is every query parameter as `name:value` plus
//!   a newline, sorted by the decoded name and value in byte order. The
//!   values are the decoded (raw) values: the wire URL may carry the
//!   percent-encoded form, the signature sees the raw one.
//! - The string ends without a trailing newline.
//!
//! The HMAC runs over the decoded account key with
//! `std.crypto.auth.hmac.sha2.HmacSha256`, the same primitive the SAS signer
//! of `src/eventhubs/auth/sas.zig` uses (issue #13), and the signature is
//! the standard base64 of the 32-byte digest.
//!
//! The date the blob client signs with is an RFC 1123 GMT string;
//! `formatRfc1123` is the formatter, and its golden vectors below were
//! produced with an independent Python computation of the same calendar.

const std = @import("std");

const Allocator = std.mem.Allocator;

/// A name/value header pair. The signer and the blob transport both carry
/// headers in this shape: the signer reads the wire headers the client
/// sends and canonicalizes them, and the transport sends them unchanged.
pub const Header = struct {
    name: []const u8,
    value: []const u8,
};

/// One query parameter of a request, in its decoded (raw) form. The wire
/// URL carries the percent-encoded form; the signature sees this one.
pub const QueryParam = struct {
    name: []const u8,
    value: []const u8,
};

/// The errors of the signer that are not allocation failures.
pub const SignError = error{
    /// The account key is not valid standard base64.
    InvalidAccountKey,
} || std.mem.Allocator.Error;

/// The eleven standard header names of the canonical string, in the order
/// the canonical string carries them. The lookup is case-insensitive.
const standard_headers = [_][]const u8{
    "Content-Encoding",
    "Content-Language",
    "Content-Length",
    "Content-MD5",
    "Content-Type",
    "Date",
    "If-Modified-Since",
    "If-Match",
    "If-None-Match",
    "If-Unmodified-Since",
    "Range",
};

/// The prefix of the headers that join the canonicalized-headers section.
const ms_header_prefix = "x-ms-";

/// Decode the base64 account key into the raw bytes the HMAC runs over. An
/// invalid base64 key reports `error.InvalidAccountKey` at client
/// construction, so the failure surfaces at open time and not as an opaque
/// 403 later.
pub fn decodeAccountKey(gpa: Allocator, key_b64: []const u8) SignError![]u8 {
    const size = std.base64.standard.Decoder.calcSizeForSlice(key_b64) catch
        return error.InvalidAccountKey;
    const key = try gpa.alloc(u8, size);
    errdefer gpa.free(key);
    std.base64.standard.Decoder.decode(key, key_b64) catch return error.InvalidAccountKey;
    return key;
}

/// Build the canonical string to sign.
///
/// - `verb` is the upper-case HTTP method, `PUT` or `GET`.
/// - `headers` is the header list the client sends, minus `Host` and
///   `Authorization`. The eleven standard names are read case-insensitively;
///   every `x-ms-*` header joins the canonicalized-headers section with its
///   name lowercased.
/// - `resource` is the canonicalized resource path, account-prefixed, as
///   the caller spells it.
/// - `query` is the query parameters in their decoded form, in any order:
///   the signer sorts them.
///
/// The caller owns the result.
pub fn stringToSign(
    gpa: Allocator,
    verb: []const u8,
    headers: []const Header,
    resource: []const u8,
    query: []const QueryParam,
) Allocator.Error![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);

    // The verb line and the eleven standard header lines. An absent header
    // contributes an empty line, and a Content-Length of zero contributes
    // an empty line too: the empty body signs as empty.
    try out.appendSlice(gpa, verb);
    try out.append(gpa, '\n');
    for (standard_headers) |name| {
        const value = findHeaderValue(headers, name) orelse "";
        try out.appendSlice(gpa, if (isZeroContentLength(name, value)) "" else value);
        try out.append(gpa, '\n');
    }

    // The canonicalized headers: the x-ms-* headers with lowercased names,
    // sorted in the culture order of the service, each as name:value plus a
    // newline.
    var ms_headers: std.ArrayListUnmanaged(LoweredHeader) = .empty;
    defer {
        for (ms_headers.items) |header| gpa.free(header.name);
        ms_headers.deinit(gpa);
    }
    for (headers) |header| {
        if (!hasMsPrefix(header.name)) continue;
        const lowered = try lowerAscii(gpa, header.name);
        // Guard the lowercased name until the list takes it: a failed grow
        // would otherwise leave it allocated and unreferenced.
        errdefer gpa.free(lowered);
        try ms_headers.append(gpa, .{ .name = lowered, .value = header.value });
    }
    std.mem.sort(LoweredHeader, ms_headers.items, {}, lowerNameLess);
    for (ms_headers.items) |header| {
        try out.appendSlice(gpa, header.name);
        try out.append(gpa, ':');
        try out.appendSlice(gpa, header.value);
        try out.append(gpa, '\n');
    }

    // The canonicalized resource, with no trailing newline of its own: the
    // query lines that follow carry their own leading newline, and the
    // string ends without one when no query follows.
    try out.appendSlice(gpa, resource);

    // The canonicalized query: the decoded name and value of every
    // parameter as name:value, sorted by the pair in byte order, each
    // preceded by a newline.
    const sorted_query = try gpa.alloc(QueryParam, query.len);
    defer gpa.free(sorted_query);
    @memcpy(sorted_query, query);
    std.mem.sort(QueryParam, sorted_query, {}, queryPairLess);
    for (sorted_query) |param| {
        try out.append(gpa, '\n');
        try out.appendSlice(gpa, param.name);
        try out.append(gpa, ':');
        try out.appendSlice(gpa, param.value);
    }

    return out.toOwnedSlice(gpa);
}

/// One x-ms header with its name lowercased: the allocation the canonical
/// form needs, owned by the scratch list of `stringToSign`.
const LoweredHeader = struct {
    name: []u8,
    value: []const u8,
};

/// The value of `name` among `headers`, compared case-insensitively, or
/// null when no header carries it.
fn findHeaderValue(headers: []const Header, name: []const u8) ?[]const u8 {
    for (headers) |header| {
        if (std.ascii.eqlIgnoreCase(header.name, name)) return header.value;
    }
    return null;
}

/// True for the Content-Length zero of an empty body: the line signs
/// empty, the shape both reference SDKs pin.
fn isZeroContentLength(name: []const u8, value: []const u8) bool {
    return std.ascii.eqlIgnoreCase(name, "Content-Length") and
        std.mem.eql(u8, value, "0");
}

/// True when `name` carries the x-ms- prefix, compared case-insensitively.
fn hasMsPrefix(name: []const u8) bool {
    return name.len >= ms_header_prefix.len and
        std.ascii.eqlIgnoreCase(name[0..ms_header_prefix.len], ms_header_prefix);
}

/// Lowercase an ASCII name into a fresh allocation.
fn lowerAscii(gpa: Allocator, name: []const u8) Allocator.Error![]u8 {
    const lowered = try gpa.alloc(u8, name.len);
    for (name, 0..) |byte, i| lowered[i] = std.ascii.toLower(byte);
    return lowered;
}

/// The sort comparator of the canonicalized headers: the culture-aware
/// comparison of the lowercased names.
fn lowerNameLess(_: void, lhs: LoweredHeader, rhs: LoweredHeader) bool {
    return headerNameLess(lhs.name, rhs.name);
}

/// The sort comparator of the canonicalized query: the byte order of the
/// decoded name, then of the value. The reference SDKs sort the query in
/// byte order and the header names in the culture order; the two orders
/// differ only on the hyphen and digit names the culture table weighs.
fn queryPairLess(_: void, lhs: QueryParam, rhs: QueryParam) bool {
    const order = std.mem.order(u8, lhs.name, rhs.name);
    if (order != .eq) return order == .lt;
    return std.mem.order(u8, lhs.value, rhs.value) == .lt;
}

/// The base64 HMAC-SHA256 signature of `string_to_sign` under the raw
/// account key `key`. The caller owns the result.
pub fn hmacSignature(gpa: Allocator, key: []const u8, string_to_sign: []const u8) ![]u8 {
    var mac: [std.crypto.auth.hmac.sha2.HmacSha256.mac_length]u8 = undefined;
    std.crypto.auth.hmac.sha2.HmacSha256.create(&mac, string_to_sign, key);
    const b64 = try gpa.alloc(u8, std.base64.standard.Encoder.calcSize(mac.len));
    _ = std.base64.standard.Encoder.encode(b64, &mac);
    return b64;
}

/// Format `epoch_seconds` as the RFC 1123 GMT date string the `x-ms-date`
/// header carries, for example `Tue, 14 Nov 2023 22:13:20 GMT`. The caller
/// owns the result.
pub fn formatRfc1123(gpa: Allocator, epoch_seconds: i64) ![]u8 {
    // Split into whole days and the seconds of the day. The floor division
    // keeps the seconds of the day in 0..86399 for the negative days too.
    const days = @divFloor(epoch_seconds, 86_400);
    const seconds_of_day = epoch_seconds - days * 86_400;
    const hour = @divTrunc(seconds_of_day, 3600);
    const minute = @mod(@divTrunc(seconds_of_day, 60), 60);
    const second = @mod(seconds_of_day, 60);

    const date = civilFromDays(days);
    // Day 0 of the epoch is a Thursday, and the week array starts at
    // Sunday.
    const weekday = week_days[@intCast(@mod(days + 4, 7))];

    return std.fmt.allocPrint(
        gpa,
        "{s}, {d:0>2} {s} {d:0>4} {d:0>2}:{d:0>2}:{d:0>2} GMT",
        .{
            weekday,
            date.day,
            month_names[date.month - 1],
            // The zero padding of the signed integer formats the sign, so
            // the fields format as unsigned. The year is post-epoch for
            // every date the x-ms-date header carries.
            @as(u32, @intCast(date.year)),
            @as(u8, @intCast(hour)),
            @as(u8, @intCast(minute)),
            @as(u8, @intCast(second)),
        },
    );
}

const week_days = [_][]const u8{ "Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat" };
const month_names = [_][]const u8{
    "Jan",
    "Feb",
    "Mar",
    "Apr",
    "May",
    "Jun",
    "Jul",
    "Aug",
    "Sep",
    "Oct",
    "Nov",
    "Dec",
};

/// The civil date of `days` days after the Unix epoch, from the calendar
/// arithmetic the reference date libraries use: the year restarts at March
/// so the leap day sits at the end of the year, and the era arithmetic
/// carries the four-year cycle through the four hundred year leap rule.
fn civilFromDays(days: i64) struct { year: i64, month: u8, day: u8 } {
    const z = days + 719_468;
    const era = @divTrunc(if (z >= 0) z else z - 146_096, 146_097);
    const doe = z - era * 146_097; // [0, 146096]
    const yoe = @divTrunc(doe - @divTrunc(doe, 1460) + @divTrunc(doe, 36_524) - @divTrunc(doe, 146_096), 365); // [0, 399]
    const year = yoe + era * 400;
    const doy = doe - (365 * yoe + @divTrunc(yoe, 4) - @divTrunc(yoe, 100)); // [0, 365]
    const mp = @divTrunc(5 * doy + 2, 153); // [0, 11]
    const day = doy - @divTrunc(153 * mp + 2, 5) + 1; // [1, 31]
    const month = mp + @as(i64, if (mp < 10) 3 else -9); // [1, 12]
    return .{
        .year = year + @as(i64, if (month <= 2) 1 else 0),
        .month = @intCast(month),
        .day = @intCast(day),
    };
}

/// The culture-aware comparison of two lowercased header names, the order
/// the storage service uses for the canonicalized headers. Port of the
/// weight-table comparator the C++ and Python reference SDKs carry.
fn headerNameLess(lhs: []const u8, rhs: []const u8) bool {
    // The three comparison levels of the .NET culture-aware comparison the
    // service runs on the canonicalized header names. Level zero weighs the
    // ordinary characters and treats the hyphen and a few punctuation marks
    // as ignorable; level one weighs the digits; level two weighs the case
    // marks, which never weigh for the lowercased names the signer feeds
    // it. The tables are the ones the C++ and Python reference SDKs carry.
    const tables = [_][128]i32{ culture_table_lv0, culture_table_lv2, culture_table_lv4 };

    var curr_level: usize = 0;
    var i: usize = 0;
    var j: usize = 0;
    while (curr_level < tables.len) {
        if (curr_level == tables.len - 1 and i != j) {
            // The last level settles the names that survived every earlier
            // level as equivalent: the longer one loses, the way the
            // reference comparator settles them.
            return i > j;
        }
        const w1: i32 = weightAt(&tables[curr_level], lhs, i);
        const w2: i32 = weightAt(&tables[curr_level], rhs, j);
        if (w1 == 1 and w2 == 1) {
            // Both names are exhausted at this level: start the next one.
            i = 0;
            j = 0;
            curr_level += 1;
        } else if (w1 == w2) {
            i += 1;
            j += 1;
        } else if (w1 == 0) {
            i += 1;
        } else if (w2 == 0) {
            j += 1;
        } else {
            return w1 < w2;
        }
    }
    return false;
}

/// The weight of the byte at `index` of `name` in one comparison level:
/// the table weight of the byte, the end marker 1 past the end of the
/// name, and the end marker for the bytes above ASCII the tables carry no
/// weight for.
fn weightAt(table: *const [128]i32, name: []const u8, index: usize) i32 {
    if (index >= name.len) return 1;
    if (name[index] >= 128) return 1;
    return table[name[index]];
}

// The weight tables of the culture-aware comparison, port from the C++
// reference SDK at sdk/storage/azure-storage-common/src/shared_key_policy.cpp.
const culture_table_lv0 = [128]i32{
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,
    0x000, 0x71c, 0x000, 0x71f, 0x721, 0x723, 0x725, 0x000, 0x000, 0x000, 0x72d, 0x803, 0x000, 0x000, 0x733, 0x000,
    0xd03, 0xd1a, 0xd1c, 0xd1e, 0xd20, 0xd22, 0xd24, 0xd26, 0xd28, 0xd2a, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,
    0x000, 0xe02, 0xe09, 0xe0a, 0xe1a, 0xe21, 0xe23, 0xe25, 0xe2c, 0xe32, 0xe35, 0xe36, 0xe48, 0xe51, 0xe70, 0xe7c,
    0xe7e, 0xe89, 0xe8a, 0xe91, 0xe99, 0xe9f, 0xea2, 0xea4, 0xea6, 0xea7, 0xea9, 0x000, 0x000, 0x000, 0x743, 0x744,
    0x748, 0xe02, 0xe09, 0xe0a, 0xe1a, 0xe21, 0xe23, 0xe25, 0xe2c, 0xe32, 0xe35, 0xe36, 0xe48, 0xe51, 0xe70, 0xe7c,
    0xe7e, 0xe89, 0xe8a, 0xe91, 0xe99, 0xe9f, 0xea2, 0xea4, 0xea6, 0xea7, 0xea9, 0x000, 0x74c, 0x000, 0x750, 0x000,
};

const culture_table_lv2 = [128]i32{
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,
    0x000, 0x012, 0x012, 0x012, 0x012, 0x012, 0x012, 0x012, 0x012, 0x012, 0x012, 0x012, 0x012, 0x012, 0x012, 0x012,
    0x012, 0x012, 0x012, 0x012, 0x012, 0x012, 0x012, 0x012, 0x012, 0x012, 0x012, 0x000, 0x000, 0x000, 0x000, 0x000,
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,
};

const culture_table_lv4 = [128]i32{
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,  0x000, 0x000, 0x000, 0x000, 0x000, 0x000,  0x000, 0x000,
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,  0x000, 0x000, 0x000, 0x000, 0x000, 0x000,  0x000, 0x000,
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x8012, 0x000, 0x000, 0x000, 0x000, 0x000, 0x8212, 0x000, 0x000,
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,  0x000, 0x000, 0x000, 0x000, 0x000, 0x000,  0x000, 0x000,
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,  0x000, 0x000, 0x000, 0x000, 0x000, 0x000,  0x000, 0x000,
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,  0x000, 0x000, 0x000, 0x000, 0x000, 0x000,  0x000, 0x000,
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,  0x000, 0x000, 0x000, 0x000, 0x000, 0x000,  0x000, 0x000,
    0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000, 0x000,  0x000, 0x000, 0x000, 0x000, 0x000, 0x000,  0x000, 0x000,
};

// -------------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------------

const testing = std.testing;

// The golden vector below was produced with an independent Python
// computation of the reference algorithm (hmac/sha256 over the decoded key,
// the canonical string spelled out line by line) and pins the canonical
// string of the create-blob request: the empty Content-Length line of the
// empty body, the culture-ordered x-ms headers, and the resource path with
// the percent-encoded `$` of the consumer group segment.
const golden_key_b64 = "MDEyMzQ1Njc4OWFiY2RlZg=="; // base64 of "0123456789abcdef"
const golden_date = "Tue, 14 Nov 2023 22:13:20 GMT";
const golden_api_version = "2025-07-05";
const golden_resource =
    "/testaccount/checkpoints/ns-test.servicebus.windows.net/my-eventhub/%24default/checkpoint/0";
const golden_string_to_sign =
    "PUT\n" ++
    "\n" ++ // Content-Encoding
    "\n" ++ // Content-Language
    "\n" ++ // Content-Length: the empty body signs as empty
    "\n" ++ // Content-MD5
    "\n" ++ // Content-Type
    "\n" ++ // Date
    "\n" ++ // If-Modified-Since
    "\n" ++ // If-Match
    "*\n" ++ // If-None-Match
    "\n" ++ // If-Unmodified-Since
    "\n" ++ // Range
    "x-ms-blob-type:BlockBlob\n" ++
    "x-ms-date:" ++ golden_date ++ "\n" ++
    "x-ms-meta-ownerid:owner-1\n" ++
    "x-ms-version:" ++ golden_api_version ++ "\n" ++
    golden_resource;
const golden_signature = "lZCP/tgbQQ36/hEtLok5UOu0xzwMPLX42RwAqxeijrU=";

fn goldenPutHeaders() [5]Header {
    return .{
        .{ .name = "x-ms-blob-type", .value = "BlockBlob" },
        .{ .name = "x-ms-date", .value = golden_date },
        .{ .name = "x-ms-meta-ownerid", .value = "owner-1" },
        .{ .name = "x-ms-version", .value = golden_api_version },
        .{ .name = "If-None-Match", .value = "*" },
    };
}

test "the golden string to sign matches the independent computation" {
    const headers = goldenPutHeaders();
    const sts = try stringToSign(
        testing.allocator,
        "PUT",
        &headers,
        golden_resource,
        &.{},
    );
    defer testing.allocator.free(sts);
    try testing.expectEqualStrings(golden_string_to_sign, sts);
}

test "the golden signature matches the independent computation" {
    const key = try decodeAccountKey(testing.allocator, golden_key_b64);
    defer testing.allocator.free(key);
    const sig = try hmacSignature(testing.allocator, key, golden_string_to_sign);
    defer testing.allocator.free(sig);
    try testing.expectEqualStrings(golden_signature, sig);
}

test "the account key decodes from base64 and rejects invalid input" {
    const key = try decodeAccountKey(testing.allocator, golden_key_b64);
    defer testing.allocator.free(key);
    try testing.expectEqualStrings("0123456789abcdef", key);

    // Not base64 at all, and a base64 string with an invalid character.
    try testing.expectError(error.InvalidAccountKey, decodeAccountKey(testing.allocator, "not base64!"));
    try testing.expectError(error.InvalidAccountKey, decodeAccountKey(testing.allocator, "!!!!"));
}

test "the content length zero line is empty and a real length is carried" {
    // An empty body: Content-Length "0" signs as the empty line.
    const zero = [_]Header{
        .{ .name = "Content-Length", .value = "0" },
    };
    const zero_sts = try stringToSign(testing.allocator, "PUT", &zero, "/acct/container/blob", &.{});
    defer testing.allocator.free(zero_sts);
    try testing.expectEqualStrings("PUT\n\n\n\n\n\n\n\n\n\n\n\n/acct/container/blob", zero_sts);

    // A real length joins the third line.
    const real = [_]Header{
        .{ .name = "Content-Length", .value = "42" },
    };
    const real_sts = try stringToSign(testing.allocator, "PUT", &real, "/acct/container/blob", &.{});
    defer testing.allocator.free(real_sts);
    try testing.expectEqualStrings("PUT\n\n\n42\n\n\n\n\n\n\n\n\n/acct/container/blob", real_sts);
}

test "the standard header lookup is case-insensitive" {
    const headers = [_]Header{
        .{ .name = "if-match", .value = "etag-1" },
    };
    const sts = try stringToSign(testing.allocator, "PUT", &headers, "/acct/container/blob", &.{});
    defer testing.allocator.free(sts);
    // The If-Match value lands on the ninth line of the canonical string.
    try testing.expect(std.mem.indexOf(u8, sts, "\n\n\n\n\n\n\netag-1\n\n\n\n") != null);
}

test "the x-ms headers sort in the culture order of the service" {
    // The golden order of the create-blob request: blob-type, date, meta,
    // version. The signer must not depend on the input order.
    const shuffled = [_]Header{
        .{ .name = "x-ms-version", .value = golden_api_version },
        .{ .name = "x-ms-meta-ownerid", .value = "owner-1" },
        .{ .name = "x-ms-date", .value = golden_date },
        .{ .name = "x-ms-blob-type", .value = "BlockBlob" },
    };
    const sts = try stringToSign(testing.allocator, "PUT", &shuffled, golden_resource, &.{});
    defer testing.allocator.free(sts);

    const blob_at = std.mem.indexOf(u8, sts, "x-ms-blob-type:").?;
    const date_at = std.mem.indexOf(u8, sts, "x-ms-date:").?;
    const meta_at = std.mem.indexOf(u8, sts, "x-ms-meta-ownerid:").?;
    const version_at = std.mem.indexOf(u8, sts, "x-ms-version:").?;
    try testing.expect(blob_at < date_at);
    try testing.expect(date_at < meta_at);
    try testing.expect(meta_at < version_at);
}

test "the culture order diverges from the byte order on hyphen and digit names" {
    // The byte sort puts "x-ms-meta-a-b" before "x-ms-meta-ab" (the hyphen
    // byte is below the letters); the culture order the service uses puts
    // "x-ms-meta-ab" first, because the hyphen only weighs in the last
    // comparison level. The same divergence holds for a digit against a
    // hyphen: "x-ms-meta-a1" precedes "x-ms-meta-a-b" in the culture order,
    // and the byte order says the opposite. A signer that swapped the two
    // orders fails the live service with a signature mismatch, and these
    // two cases are where it shows.
    try testing.expect(headerNameLess("x-ms-meta-ab", "x-ms-meta-a-b"));
    try testing.expect(!headerNameLess("x-ms-meta-a-b", "x-ms-meta-ab"));
    try testing.expect(headerNameLess("x-ms-meta-a1", "x-ms-meta-a-b"));
    // The ordinary alphabetical order agrees with the byte sort.
    try testing.expect(headerNameLess("x-ms-blob-type", "x-ms-date"));
    try testing.expect(headerNameLess("x-ms-date", "x-ms-meta-ownerid"));
    try testing.expect(headerNameLess("x-ms-meta-offset", "x-ms-meta-ownerid"));
    try testing.expect(headerNameLess("x-ms-meta-ownerid", "x-ms-version"));
    // Equal names are not less in either direction.
    try testing.expect(!headerNameLess("x-ms-date", "x-ms-date"));
}

test "the query parameters sort by name and value and the string ends without a newline" {
    // The list request of the blob client, in scrambled order.
    const query = [_]QueryParam{
        .{ .name = "restype", .value = "container" },
        .{ .name = "prefix", .value = "ns/hub/checkpoint/" },
        .{ .name = "comp", .value = "list" },
        .{ .name = "include", .value = "metadata" },
        .{ .name = "marker", .value = "marker-1" },
    };
    const sts = try stringToSign(
        testing.allocator,
        "GET",
        &.{},
        "/testaccount/checkpoints",
        &query,
    );
    defer testing.allocator.free(sts);

    // The query lines carry the decoded values in byte order of the name,
    // and the canonical string ends with the last query line: no trailing
    // newline.
    try testing.expectEqualStrings(
        "GET\n" ++
            "\n\n\n\n\n\n\n\n\n\n\n" ++
            "/testaccount/checkpoints\n" ++
            "comp:list\n" ++
            "include:metadata\n" ++
            "marker:marker-1\n" ++
            "prefix:ns/hub/checkpoint/\n" ++
            "restype:container",
        sts,
    );
}

test "the RFC 1123 formatter matches the independent vectors" {
    // The vectors were produced with an independent Python computation of
    // the same calendar (datetime.strftime with the C locale).
    const cases = [_]struct { seconds: i64, expected: []const u8 }{
        .{ .seconds = 0, .expected = "Thu, 01 Jan 1970 00:00:00 GMT" },
        .{ .seconds = 1_700_000_000, .expected = "Tue, 14 Nov 2023 22:13:20 GMT" },
        .{ .seconds = 951_782_400, .expected = "Tue, 29 Feb 2000 00:00:00 GMT" },
        .{ .seconds = -86_400, .expected = "Wed, 31 Dec 1969 00:00:00 GMT" },
    };
    for (cases) |case| {
        const text = try formatRfc1123(testing.allocator, case.seconds);
        defer testing.allocator.free(text);
        try testing.expectEqualStrings(case.expected, text);
    }
}
