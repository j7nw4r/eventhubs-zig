//! The purpose-built XML tokenizer of the blob storage client.
//!
//! Zig 0.16 std has no XML parser, and the blob client needs exactly two
//! documents: the List Blobs page (the `Blob/Name`, `Properties/Etag`,
//! `Properties/Last-Modified`, and `Metadata` elements plus the
//! `NextMarker` continuation token) and the error body (`Error/Code` and
//! `Error/Message` for the services that predate the `x-ms-error-code`
//! header). This module is the smallest parser that reads those two
//! documents faithfully and nothing more.
//!
//! The parser is a recursive descent over the tag stream. It handles the
//! XML declaration, comments, processing instructions, elements with
//! double- or single-quoted attributes, self-closing elements, and the five
//! named entities plus the numeric ones (`&#65;`, `&#x41;`) in the text
//! content. It does not handle CDATA sections, doctypes, namespaces, or
//! mixed-content queries: the service never emits them in these two
//! documents, and a document that does reports a parse error instead of
//! guessing.
//!
//! The tree borrows the element names and the attribute name and value
//! slices from the input document, and owns the attribute arrays, the
//! children, and the text content, which is entity-decoded into owned
//! memory: a blob name with an `&amp;` in it comes back decoded, and the
//! caller frees the tree with `Node.deinit`. Element and attribute names
//! match exactly; the two documents the client reads carry no namespace
//! prefixes.

const std = @import("std");

const Allocator = std.mem.Allocator;

/// The errors of the parser that are not allocation failures.
pub const ParseError = error{
    /// The document ended in the middle of an element, an attribute, or an
    /// entity reference.
    UnexpectedEndOfInput,
    /// A tag was expected where the document carried something else: text
    /// before the root element, or a non-tag character where a child was
    /// expected.
    ExpectedTagOpen,
    /// Content followed the root element other than whitespace, a comment,
    /// or a processing instruction.
    TrailingContent,
    /// A close tag named a different element than the one it closed.
    MismatchedCloseTag,
    /// An element name was empty or carried a character that cannot start
    /// a name in these documents.
    InvalidElementName,
    /// An attribute was malformed: no `=`, or an unterminated value.
    InvalidAttribute,
    /// An entity reference was malformed or unknown.
    InvalidEntity,
} || std.mem.Allocator.Error;

/// One attribute of an element. The name and value slices borrow the input
/// document: the attribute values of the two documents the client reads
/// carry no entity references, and the parser does not decode them. The
/// array that carries them is owned and freed with `Node.deinit`.
pub const Attribute = struct {
    name: []const u8,
    value: []const u8,
};

/// One parsed element. The `name` and the attribute name and value slices
/// borrow the input document; the `attrs` array, the `children`, and the
/// `text` are owned and freed with `deinit`. The `text` is the
/// entity-decoded character data of this element only: the text of a child
/// element stays with the child.
pub const Node = struct {
    name: []const u8,
    attrs: []const Attribute,
    children: []const Node,
    text: []const u8,

    /// Free the owned attribute array, the owned children (recursively),
    /// and the owned text, with the allocator `parse` was given. The
    /// borrowed name and attribute slices are not touched.
    pub fn deinit(self: Node, gpa: Allocator) void {
        for (self.children) |child_node| child_node.deinit(gpa);
        if (self.children.len > 0) gpa.free(self.children);
        if (self.text.len > 0) gpa.free(self.text);
        if (self.attrs.len > 0) gpa.free(self.attrs);
    }
};

/// Parse `doc` into the root element. The call fails with a `ParseError`
/// variant when the document is not the well-formed XML these two documents
/// are.
pub fn parse(gpa: Allocator, doc: []const u8) ParseError!Node {
    var parser = Parser{ .gpa = gpa, .doc = doc };
    return parser.parseDocument();
}

/// The bytes that stop an element or an attribute name.
fn isNameStop(c: u8) bool {
    return c == ' ' or c == '\t' or c == '\r' or c == '\n' or c == '/' or c == '>' or c == '?';
}

fn isAttrNameStop(c: u8) bool {
    return c == ' ' or c == '\t' or c == '\r' or c == '\n' or c == '=' or c == '/' or c == '>' or c == '?';
}

fn isXmlSpace(c: u8) bool {
    return c == ' ' or c == '\t' or c == '\r' or c == '\n';
}

/// The recursive descent parser over the tag stream of one document.
const Parser = struct {
    gpa: Allocator,
    doc: []const u8,
    pos: usize = 0,

    fn parseDocument(self: *Parser) ParseError!Node {
        try self.skipMisc();
        if (self.pos >= self.doc.len) return error.UnexpectedEndOfInput;
        if (self.doc[self.pos] != '<') return error.ExpectedTagOpen;
        const root = try self.parseElement();
        // The root owns its allocations from here on: a failure of the
        // trailing checks frees it with the document.
        errdefer root.deinit(self.gpa);
        try self.skipMisc();
        if (self.pos < self.doc.len) return error.TrailingContent;
        return root;
    }

    /// Skip the whitespace, the comments, and the processing instructions
    /// that sit between the elements.
    fn skipMisc(self: *Parser) ParseError!void {
        while (self.pos < self.doc.len) {
            if (isXmlSpace(self.doc[self.pos])) {
                self.pos += 1;
            } else if (std.mem.startsWith(u8, self.doc[self.pos..], "<!--")) {
                const end = std.mem.indexOf(u8, self.doc[self.pos + 4 ..], "-->") orelse
                    return error.UnexpectedEndOfInput;
                self.pos += 4 + end + 3;
            } else if (std.mem.startsWith(u8, self.doc[self.pos..], "<?")) {
                const end = std.mem.indexOf(u8, self.doc[self.pos + 2 ..], "?>") orelse
                    return error.UnexpectedEndOfInput;
                self.pos += 2 + end + 2;
            } else {
                return;
            }
        }
    }

    /// Parse one element, positioned at its open tag. The call consumes
    /// the element through its close tag.
    fn parseElement(self: *Parser) ParseError!Node {
        std.debug.assert(self.doc[self.pos] == '<');
        self.pos += 1;

        // The element name.
        const name_start = self.pos;
        while (self.pos < self.doc.len and !isNameStop(self.doc[self.pos])) self.pos += 1;
        if (self.pos == name_start) return error.InvalidElementName;
        const name = self.doc[name_start..self.pos];

        // The attributes, then the open tag end.
        var attrs: std.ArrayListUnmanaged(Attribute) = .empty;
        errdefer attrs.deinit(self.gpa);
        var self_closing = false;
        while (true) {
            self.skipSpace();
            if (self.pos >= self.doc.len) return error.UnexpectedEndOfInput;
            const c = self.doc[self.pos];
            if (c == '>') {
                self.pos += 1;
                break;
            }
            if (c == '/') {
                self.pos += 1;
                if (self.pos >= self.doc.len or self.doc[self.pos] != '>') {
                    return error.UnexpectedEndOfInput;
                }
                self.pos += 1;
                self_closing = true;
                break;
            }

            // One attribute: the name, the `=`, and the quoted value. The
            // value is not entity-decoded: the attributes of the two
            // documents the client reads carry no references.
            const attr_name_start = self.pos;
            while (self.pos < self.doc.len and !isAttrNameStop(self.doc[self.pos])) self.pos += 1;
            if (self.pos == attr_name_start) return error.InvalidAttribute;
            const attr_name = self.doc[attr_name_start..self.pos];
            self.skipSpace();
            if (self.pos >= self.doc.len or self.doc[self.pos] != '=') return error.InvalidAttribute;
            self.pos += 1;
            self.skipSpace();
            if (self.pos >= self.doc.len) return error.UnexpectedEndOfInput;
            const quote = self.doc[self.pos];
            if (quote != '"' and quote != '\'') return error.InvalidAttribute;
            self.pos += 1;
            const value_start = self.pos;
            while (self.pos < self.doc.len and self.doc[self.pos] != quote) self.pos += 1;
            if (self.pos >= self.doc.len) return error.UnexpectedEndOfInput;
            const attr_value = self.doc[value_start..self.pos];
            self.pos += 1;
            try attrs.append(self.gpa, .{ .name = attr_name, .value = attr_value });
        }

        const attr_slice = try finishAttrs(&attrs, self.gpa);
        if (self_closing) {
            return .{ .name = name, .attrs = attr_slice, .children = &.{}, .text = "" };
        }

        // The children and the character data, through the close tag. The
        // attribute array is already owned at this point: a failure below
        // frees it with the partial children and text.
        var children: std.ArrayListUnmanaged(Node) = .empty;
        errdefer {
            for (children.items) |child_node| child_node.deinit(self.gpa);
            children.deinit(self.gpa);
        }
        var text: std.ArrayList(u8) = .empty;
        errdefer text.deinit(self.gpa);
        errdefer if (attr_slice.len > 0) self.gpa.free(attr_slice);

        while (true) {
            // The character data up to the next `<`.
            const data_start = self.pos;
            while (self.pos < self.doc.len and self.doc[self.pos] != '<') self.pos += 1;
            if (self.pos > data_start) {
                try self.appendDecodedText(&text, self.doc[data_start..self.pos]);
            }
            if (self.pos >= self.doc.len) return error.UnexpectedEndOfInput;

            if (std.mem.startsWith(u8, self.doc[self.pos..], "</")) {
                // The close tag: the name must match the open tag.
                self.pos += 2;
                const close_name_start = self.pos;
                while (self.pos < self.doc.len and !isNameStop(self.doc[self.pos])) self.pos += 1;
                const close_name = self.doc[close_name_start..self.pos];
                if (!std.mem.eql(u8, close_name, name)) return error.MismatchedCloseTag;
                self.skipSpace();
                if (self.pos >= self.doc.len or self.doc[self.pos] != '>') {
                    return error.UnexpectedEndOfInput;
                }
                self.pos += 1;
                return .{
                    .name = name,
                    .attrs = attr_slice,
                    .children = try finishChildren(&children, self.gpa),
                    .text = try finishText(&text, self.gpa),
                };
            }

            if (std.mem.startsWith(u8, self.doc[self.pos..], "<!--")) {
                // A comment between the children.
                const end = std.mem.indexOf(u8, self.doc[self.pos + 4 ..], "-->") orelse
                    return error.UnexpectedEndOfInput;
                self.pos += 4 + end + 3;
                continue;
            }

            if (std.mem.startsWith(u8, self.doc[self.pos..], "<?")) {
                // A processing instruction between the children.
                const end = std.mem.indexOf(u8, self.doc[self.pos + 2 ..], "?>") orelse
                    return error.UnexpectedEndOfInput;
                self.pos += 2 + end + 2;
                continue;
            }

            // A child element.
            const child_node = try self.parseElement();
            // The child owns its allocations until the append takes them:
            // a failing append frees the child here.
            errdefer child_node.deinit(self.gpa);
            try children.append(self.gpa, child_node);
        }
    }

    fn skipSpace(self: *Parser) void {
        while (self.pos < self.doc.len and isXmlSpace(self.doc[self.pos])) self.pos += 1;
    }

    /// Append `raw` to `text`, decoding the entity references on the way.
    fn appendDecodedText(self: *Parser, text: *std.ArrayList(u8), raw: []const u8) ParseError!void {
        var i: usize = 0;
        while (i < raw.len) {
            if (raw[i] != '&') {
                const start = i;
                while (i < raw.len and raw[i] != '&') i += 1;
                try text.appendSlice(self.gpa, raw[start..i]);
                continue;
            }
            // The entity reference: the name or the number between the `&`
            // and the `;`.
            const semi = std.mem.indexOfScalarPos(u8, raw, i + 1, ';') orelse
                return error.InvalidEntity;
            try self.appendEntity(text, raw[i + 1 .. semi]);
            i = semi + 1;
        }
    }

    /// Append the character one entity reference decodes to.
    fn appendEntity(self: *Parser, text: *std.ArrayList(u8), body: []const u8) ParseError!void {
        if (body.len > 0 and body[0] == '#') {
            // The numeric reference: `&#65;` or `&#x41;`.
            const digits = body[1..];
            const codepoint: u32 = if (digits.len > 1 and (digits[0] == 'x' or digits[0] == 'X'))
                std.fmt.parseInt(u32, digits[1..], 16) catch return error.InvalidEntity
            else
                std.fmt.parseInt(u32, digits, 10) catch return error.InvalidEntity;
            // The legal XML character ranges: the tab, the line feed, the
            // carriage return, the printable range below the surrogates,
            // the range above them, and the supplementary plane. Several
            // of the illegal code points produce invalid UTF-8 instead of
            // a clean failure, so the check runs before the encoding.
            const legal = codepoint == 0x9 or
                codepoint == 0xA or
                codepoint == 0xD or
                (codepoint >= 0x20 and codepoint <= 0xD7FF) or
                (codepoint >= 0xE000 and codepoint <= 0xFFFD) or
                (codepoint >= 0x10000 and codepoint <= 0x10FFFF);
            if (!legal) return error.InvalidEntity;
            try appendUtf8(text, self.gpa, codepoint);
            return;
        }
        if (std.mem.eql(u8, body, "amp")) return text.append(self.gpa, '&');
        if (std.mem.eql(u8, body, "lt")) return text.append(self.gpa, '<');
        if (std.mem.eql(u8, body, "gt")) return text.append(self.gpa, '>');
        if (std.mem.eql(u8, body, "quot")) return text.append(self.gpa, '"');
        if (std.mem.eql(u8, body, "apos")) return text.append(self.gpa, '\'');
        return error.InvalidEntity;
    }
};

/// Append one codepoint as UTF-8: one byte below U+0080, two below
/// U+0800, three below U+10000, and four for the supplementary plane.
fn appendUtf8(text: *std.ArrayList(u8), gpa: Allocator, codepoint: u32) !void {
    if (codepoint < 0x80) {
        try text.append(gpa, @intCast(codepoint));
    } else if (codepoint < 0x800) {
        try text.append(gpa, @intCast(0xC0 | (codepoint >> 6)));
        try text.append(gpa, @intCast(0x80 | (codepoint & 0x3F)));
    } else if (codepoint < 0x1_0000) {
        try text.append(gpa, @intCast(0xE0 | (codepoint >> 12)));
        try text.append(gpa, @intCast(0x80 | ((codepoint >> 6) & 0x3F)));
        try text.append(gpa, @intCast(0x80 | (codepoint & 0x3F)));
    } else {
        try text.append(gpa, @intCast(0xF0 | (codepoint >> 18)));
        try text.append(gpa, @intCast(0x80 | ((codepoint >> 12) & 0x3F)));
        try text.append(gpa, @intCast(0x80 | ((codepoint >> 6) & 0x3F)));
        try text.append(gpa, @intCast(0x80 | (codepoint & 0x3F)));
    }
}

/// The owned slice of a list that may be empty: the empty list hands back
/// the static empty slice, and a non-empty one hands back the allocation.
fn finishAttrs(list: *std.ArrayListUnmanaged(Attribute), gpa: Allocator) ![]const Attribute {
    if (list.items.len == 0) return &.{};
    return list.toOwnedSlice(gpa);
}

fn finishChildren(list: *std.ArrayListUnmanaged(Node), gpa: Allocator) ![]const Node {
    if (list.items.len == 0) return &.{};
    return list.toOwnedSlice(gpa);
}

fn finishText(list: *std.ArrayList(u8), gpa: Allocator) ![]const u8 {
    if (list.items.len == 0) return "";
    return list.toOwnedSlice(gpa);
}

/// The first child element named `name`, or null.
pub fn child(node: Node, name: []const u8) ?Node {
    for (node.children) |child_node| {
        if (std.mem.eql(u8, child_node.name, name)) return child_node;
    }
    return null;
}

/// The value of the attribute `name`, or null.
pub fn attr(node: Node, name: []const u8) ?[]const u8 {
    for (node.attrs) |attribute| {
        if (std.mem.eql(u8, attribute.name, name)) return attribute.value;
    }
    return null;
}

// -------------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------------

const testing = std.testing;

// The fixture is the shape the List Blobs operation answers: the
// declaration, the attributes of the root, the indented children, the
// self-closing empty `Marker`, the metadata elements the checkpoint store
// reads, and the empty `NextMarker` of the last page. The indentation
// between the elements is load bearing: it proves the leaf reads are not
// fooled by the whitespace between the elements.
const list_fixture =
    \\<?xml version="1.0" encoding="utf-8"?>
    \\<!-- the comment the service may carry -->
    \\<EnumerationResults ServiceEndpoint="https://testaccount.blob.core.windows.net/" ContainerName="checkpoints">
    \\  <Prefix>ns/hub/checkpoint/</Prefix>
    \\  <Marker />
    \\  <Blobs>
    \\    <Blob>
    \\      <Name>ns/hub/checkpoint/0</Name>
    \\      <Properties>
    \\        <Etag>0x8D1234567890B</Etag>
    \\        <Last-Modified>Tue, 14 Nov 2023 22:13:20 GMT</Last-Modified>
    \\        <Content-Length>0</Content-Length>
    \\      </Properties>
    \\      <Metadata>
    \\        <ownerid>owner-1</ownerid>
    \\        <offset>12345</offset>
    \\        <sequencenumber>100</sequencenumber>
    \\      </Metadata>
    \\    </Blob>
    \\    <Blob>
    \\      <Name>a&amp;b</Name>
    \\      <Properties>
    \\        <Etag>0x8DFFFFFFFFFFF</Etag>
    \\        <Last-Modified>Wed, 15 Nov 2023 00:00:00 GMT</Last-Modified>
    \\      </Properties>
    \\    </Blob>
    \\  </Blobs>
    \\  <NextMarker />
    \\</EnumerationResults>
;

const error_fixture =
    \\<Error><Code>AuthenticationFailed</Code><Message>Server failed to authenticate the request.</Message></Error>
;

test "the list fixture parses into the blob records the store reads" {
    var root = try parse(testing.allocator, list_fixture);
    defer root.deinit(testing.allocator);

    try testing.expectEqualStrings("EnumerationResults", root.name);

    const blobs = child(root, "Blobs") orelse return error.TestUnexpectedResult;
    var count: usize = 0;
    for (blobs.children) |blob| {
        if (!std.mem.eql(u8, blob.name, "Blob")) continue;
        count += 1;

        const name_node = child(blob, "Name").?;
        const props = child(blob, "Properties").?;
        const etag = child(props, "Etag").?;
        const last_modified = child(props, "Last-Modified").?;

        if (count == 1) {
            try testing.expectEqualStrings("ns/hub/checkpoint/0", name_node.text);
            try testing.expectEqualStrings("0x8D1234567890B", etag.text);
            try testing.expectEqualStrings("Tue, 14 Nov 2023 22:13:20 GMT", last_modified.text);

            const metadata = child(blob, "Metadata").?;
            try testing.expectEqualStrings("owner-1", child(metadata, "ownerid").?.text);
            try testing.expectEqualStrings("12345", child(metadata, "offset").?.text);
            try testing.expectEqualStrings("100", child(metadata, "sequencenumber").?.text);
        } else {
            // The second blob carries no Metadata element at all.
            try testing.expectEqualStrings("a&b", name_node.text);
            try testing.expectEqualStrings("0x8DFFFFFFFFFFF", etag.text);
            try testing.expect(child(blob, "Metadata") == null);
        }
    }
    try testing.expectEqual(@as(usize, 2), count);

    // The empty self-closing NextMarker is present with no text.
    const next_marker = child(root, "NextMarker").?;
    try testing.expectEqual(@as(usize, 0), next_marker.text.len);
    // The self-closing Marker carries no children either.
    const marker = child(root, "Marker").?;
    try testing.expectEqual(@as(usize, 0), marker.children.len);
}

test "the root attributes are readable" {
    var root = try parse(testing.allocator, list_fixture);
    defer root.deinit(testing.allocator);

    try testing.expectEqualStrings(
        "https://testaccount.blob.core.windows.net/",
        attr(root, "ServiceEndpoint").?,
    );
    try testing.expectEqualStrings("checkpoints", attr(root, "ContainerName").?);
    try testing.expect(attr(root, "Missing") == null);
}

test "the numeric entity decodes into the text" {
    const doc =
        \\<A><Name>x&#65;y&#x4A;z</Name></A>
    ;
    var root = try parse(testing.allocator, doc);
    defer root.deinit(testing.allocator);

    try testing.expectEqualStrings("xAyJz", child(root, "Name").?.text);
}

test "the supplementary-plane reference decodes as four byte UTF-8" {
    // U+1F600 sits above the three-byte boundary: the decoder must take
    // the four-byte branch, because the three-byte form of it is not valid
    // UTF-8.
    const doc =
        \\<A><Name>&#x1F600;</Name></A>
    ;
    var root = try parse(testing.allocator, doc);
    defer root.deinit(testing.allocator);

    try testing.expectEqualStrings("\u{1F600}", child(root, "Name").?.text);
    // The decoded text carries the four-byte sequence F0 9F 98 80.
    const text = child(root, "Name").?.text;
    try testing.expectEqualSlices(u8, &.{ 0xF0, 0x9F, 0x98, 0x80 }, text);
}

test "the illegal XML character references fail" {
    // The surrogates, the XML-forbidden control characters, and the
    // noncharacters are not legal XML characters: the parse fails instead
    // of emitting invalid UTF-8.
    try testing.expectError(
        error.InvalidEntity,
        parse(testing.allocator, "<A>&#xD800;</A>"),
    );
    try testing.expectError(
        error.InvalidEntity,
        parse(testing.allocator, "<A>&#1;</A>"),
    );
    try testing.expectError(
        error.InvalidEntity,
        parse(testing.allocator, "<A>&#xFFFE;</A>"),
    );
    try testing.expectError(
        error.InvalidEntity,
        parse(testing.allocator, "<A>&#x110000;</A>"),
    );
}

test "the error fixture exposes the code and the message" {
    var root = try parse(testing.allocator, error_fixture);
    defer root.deinit(testing.allocator);

    try testing.expectEqualStrings("Error", root.name);
    try testing.expectEqualStrings("AuthenticationFailed", child(root, "Code").?.text);
    try testing.expectEqualStrings(
        "Server failed to authenticate the request.",
        child(root, "Message").?.text,
    );
}

test "a mismatched close tag fails" {
    try testing.expectError(
        error.MismatchedCloseTag,
        parse(testing.allocator, "<A><B></C></B></A>"),
    );
}

test "a truncated document fails" {
    try testing.expectError(
        error.UnexpectedEndOfInput,
        parse(testing.allocator, "<A><B>text"),
    );
    // An unterminated attribute fails the same way.
    try testing.expectError(
        error.UnexpectedEndOfInput,
        parse(testing.allocator, "<A attr=\"x"),
    );
}

test "content after the root element fails" {
    try testing.expectError(
        error.TrailingContent,
        parse(testing.allocator, "<A></A>trailing"),
    );
    // Text before the root element fails as a missing tag open.
    try testing.expectError(
        error.ExpectedTagOpen,
        parse(testing.allocator, "junk<A></A>"),
    );
}

test "an unknown entity fails" {
    try testing.expectError(
        error.InvalidEntity,
        parse(testing.allocator, "<A>&nope;</A>"),
    );
}
