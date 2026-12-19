//! The Azure Blob Storage surface of the eventhubs module.
//!
//! The three pieces of the minimal blob client of milestone 5 (epic #40
//! §5 E4, issue #74): the SharedKey canonicalized-request signer
//! (`sign.zig`), the purpose-built XML tokenizer the list pages and the
//! error bodies read through (`xml.zig`), and the client itself
//! (`blob.zig`), with the four operations the checkpoint store of #75
//! stands on: putBlob, setBlobMetadata, listBlobs, and the error
//! extraction.
//!
//! Import the pieces through the eventhubs module:
//!
//! ```zig
//! const storage = @import("eventhubs").storage;
//! ```

/// The SharedKey canonicalized-request signer: the canonical string, the
/// HMAC-SHA256 signature, and the RFC 1123 date the blob client signs with.
pub const sign = @import("sign.zig");

/// The purpose-built XML tokenizer: the list pages and the error bodies
/// parse through it, because Zig 0.16 std carries no XML parser.
pub const xml = @import("xml.zig");

/// The minimal Azure Blob Storage client: the four operations, the error
/// extraction, and the transport seam.
pub const blob = @import("blob.zig");

test {
    _ = sign;
    _ = xml;
    _ = blob;
}
