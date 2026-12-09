#!/bin/sh
#
# The AMQP doc-comment rule.
#
# The amqp module is a deliverable of its own. Every public declaration in the
# files that src/amqp/root.zig exports must carry a `///` doc comment line
# directly above it. This script derives the exported file set from the
# `@import("name.zig")` lines of src/amqp/root.zig, adds root.zig itself, and
# fails when any `pub fn` or `pub const` line has no preceding `///` line.
#
# Usage: check-amqp-docs.sh [root-file]
# Default: src/amqp/root.zig
#
# Limits of this check. It reads bytes, so it judges the line above a
# declaration, not the prose. It cannot tell a useful doc comment from an
# empty one, and a declaration on the same line as another token escapes it.
# Code review remains the backstop. Like the purity check, every error below
# exits 2 instead of passing, so a clean report always means the tree was read.

set -eu

root_file=${1:-src/amqp/root.zig}

if [ ! -f "$root_file" ]; then
    printf 'docs: %s is not a file\n' "$root_file" >&2
    exit 2
fi

dir=$(dirname "$root_file")

# The exported set: root.zig plus every file it imports by name.
files="$root_file"
exported=$(sed -n 's/.*@import("\([a-z_0-9]*\)\.zig").*/\1/p' "$root_file")
for name in $exported; do
    if [ -f "$dir/$name.zig" ]; then
        files="$files $dir/$name.zig"
    else
        printf 'docs: %s imports %s.zig, which does not exist\n' "$root_file" "$name" >&2
        exit 2
    fi
done

found=0

for file in $files; do
    # A declaration at any indentation is public: a `pub` member of a public
    # struct or namespace ships in the package too. The preceding non-blank
    # line must start with `///` (leading whitespace allowed). awk exits 0
    # when clean, 1 when it found violations, and anything else is a read
    # failure, which must fail the build.
    set +e
    violations=$(awk -v file="$file" '
        /^[ \t]*pub (fn|const) / {
            if (prev !~ /^[ \t]*\/\/\//) {
                printf "%s:%d: %s\n", file, FNR, $0
                count++
            }
        }
        { if ($0 !~ /^[ \t]*$/) { prev = $0 } }
        END { if (count) exit 1 }
    ' "$file" 2>/dev/null)
    status=$?
    set -e
    if [ "$status" -gt 1 ]; then
        printf 'docs: cannot check %s (awk exited %s)\n' "$file" "$status" >&2
        exit 2
    fi
    if [ -n "$violations" ]; then
        printf '%s\n' "$violations" >&2
        found=1
    fi
done

if [ "$found" -ne 0 ]; then
    printf '\n' >&2
    printf 'docs: every pub fn and pub const in the amqp module must carry\n' >&2
    printf 'docs: a /// doc comment line above it. Add the comment, or take\n' >&2
    printf 'docs: the declaration out of the public surface.\n' >&2
    exit 1
fi

printf 'docs: every public declaration in the amqp module has a doc comment (%s files)\n' \
    "$(printf '%s\n' $files | wc -l | tr -d ' ')"