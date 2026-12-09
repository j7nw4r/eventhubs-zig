#!/usr/bin/env python3
"""Writes the golden fixtures of src/eventhubs/event_data.zig.

The bytes come from this encoder, which is an independent implementation of
the AMQP 1.0 encoding rules that src/amqp documents. The unit tests decode
each fixture and re-encode it, and the re-encode must match these bytes one
for one, so the wire format of the SDK stays pinned to a second reading of
the specification.

The .NET reference library was not available in the build environment where
this step landed, so this generator stands in for the .NET capture that the
step's done-when names. The encoding conventions it follows:

- A described section is 0x00, the descriptor as a ulong in the smallest
  form, and the section body.
- A composite (the header and the properties) is a described list. The list
  omits every trailing field that is null, and the size field of the small
  form counts the count field and the items.
- A map8 counts the key-value halves, so one entry reads a count of 2.
- Strings, symbols, and binary take the 8-bit length form below 256 bytes.
- Unsigned integers take the zero, small, and full forms of the codec, and
  the section descriptors 0x70 through 0x78 take the smallulong form.

Run it from the repository root, and it rewrites both fixture files beside
this script:

    python3 src/eventhubs/fixtures/generate.py
"""

import os

HEADER = 0x70
DELIVERY_ANNOTATIONS = 0x71
MESSAGE_ANNOTATIONS = 0x72
PROPERTIES = 0x73
APPLICATION_PROPERTIES = 0x74
DATA = 0x75
FOOTER = 0x78

NULL = b"\x40"


def ulong(value):
    if value == 0:
        return b"\x44"
    if value < 256:
        return b"\x53" + bytes([value])
    return b"\x80" + value.to_bytes(8, "big")


def string(text):
    data = text.encode("utf-8")
    assert len(data) < 256
    return b"\xa1" + bytes([len(data)]) + data


def symbol(text):
    data = text.encode("ascii")
    assert len(data) < 256
    return b"\xa3" + bytes([len(data)]) + data


def binary(data):
    assert len(data) < 256
    return b"\xa0" + bytes([len(data)]) + data


def list8(fields):
    """A list that omits every trailing null field."""
    count = 0
    for index, field in enumerate(fields):
        if field is not None:
            count = index + 1
    body = b"".join(NULL if field is None else field for field in fields[:count])
    return b"\xc0" + bytes([1 + len(body)]) + bytes([count]) + body


def map8(entries):
    """A map. The count field holds the number of key-value halves."""
    body = b"".join(key + value for key, value in entries)
    return b"\xc1" + bytes([1 + len(body)]) + bytes([2 * len(entries)]) + body


def described(code, body):
    return b"\x00" + ulong(code) + body


def properties_section(message_id=None, content_type=None):
    """The properties composite of the specification, with 13 fields."""
    fields = [None] * 13
    if message_id is not None:
        fields[0] = string(message_id)
    fields[6] = symbol(content_type) if content_type is not None else None
    return described(PROPERTIES, list8(fields))


def annotations_section(partition_key):
    return described(
        MESSAGE_ANNOTATIONS,
        map8([(symbol("x-opt-partition-key"), string(partition_key))]),
    )


def application_properties_section(entries):
    return described(
        APPLICATION_PROPERTIES,
        map8([(string(key), string(value)) for key, value in entries]),
    )


def data_section(payload):
    return described(DATA, binary(payload))


# The single event: body, message id, content type, and one application
# property. This is one EventData message, sent on its own with format 0.
def single_event():
    return (
        properties_section(message_id="event-0001", content_type="text/plain")
        + application_properties_section([("source", "fixture")])
        + data_section(b"hello event")
    )


# The envelope of three events, built the way Batch.takeEnvelope builds it:
# the sections of the first event stand on the envelope, the body holds one
# complete member message per data section, and the partition key annotation
# rides on every member and on the envelope.
def three_event_envelope():
    member_one = (
        annotations_section("route-key")
        + properties_section(message_id="event-0001", content_type="text/plain")
        + application_properties_section([("app", "one")])
        + data_section(b"one")
    )
    member_two = annotations_section("route-key") + data_section(b"two")
    member_three = annotations_section("route-key") + data_section(b"three")

    return (
        annotations_section("route-key")
        + properties_section(message_id="event-0001", content_type="text/plain")
        + application_properties_section([("app", "one")])
        + data_section(member_one)
        + data_section(member_two)
        + data_section(member_three)
    )


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    with open(os.path.join(here, "single_event.amqp"), "wb") as fixture:
        fixture.write(single_event())
    with open(os.path.join(here, "three_event_envelope.amqp"), "wb") as fixture:
        fixture.write(three_event_envelope())


if __name__ == "__main__":
    main()