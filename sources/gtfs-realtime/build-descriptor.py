#!/usr/bin/env python3
"""Builds gtfs-realtime.pb, the serialized FileDescriptorSet that manifest.yaml names, from the
public gtfs-realtime.proto beside it, without protoc.

This is the fallback of build-descriptor.sh, which stays the canonical path wherever protoc
exists. Both must give descriptors that are equal in content: the same file name, package, file
options, messages, nested messages, enums, fields (name, number, label, type, fully-qualified
type name, json name, default value, options), enum values and extension ranges.

It needs python3 with the `protobuf` package (google.protobuf) and nothing else. Run it as

    python3 -I sources/gtfs-realtime/build-descriptor.py sources/gtfs-realtime/0.1.0

with the version folder to write into. A published version never changes: when the .proto changes,
build into the folder of a new version.

It writes only gtfs-realtime.pb there, then checks the result before it exits 0:

  1. the set loads into a descriptor pool and the FeedMessage class can be built from it;
  2. a small FeedMessage (a header with version and timestamp, one entity with a vehicle
     position) survives serialize and parse;
  3. the field numbers, labels and types of every message, the enum values and the extension
     ranges read back from the pool equal what an independent, line-based regular-expression
     pass finds in the .proto text.

The parser here covers the subset of proto2 that gtfs-realtime.proto uses: `syntax`, `package`,
file options (only `java_package` is kept, the others are ignored), nested messages, enums,
optional / required / repeated fields of scalar, message and enum types, the field options
`default` and `deprecated`, enum value options, extension ranges and comments. Anything else is
an error, never silently skipped.
"""

import re
import sys
from pathlib import Path

from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

HERE = Path(__file__).resolve().parent
PROTO = HERE / "gtfs-realtime.proto"
OUT = None  # set by main() from the version folder given on the command line

F = descriptor_pb2.FieldDescriptorProto

SCALARS = {
    "double": F.TYPE_DOUBLE,
    "float": F.TYPE_FLOAT,
    "int64": F.TYPE_INT64,
    "uint64": F.TYPE_UINT64,
    "int32": F.TYPE_INT32,
    "fixed64": F.TYPE_FIXED64,
    "fixed32": F.TYPE_FIXED32,
    "bool": F.TYPE_BOOL,
    "string": F.TYPE_STRING,
    "bytes": F.TYPE_BYTES,
    "uint32": F.TYPE_UINT32,
    "sfixed32": F.TYPE_SFIXED32,
    "sfixed64": F.TYPE_SFIXED64,
    "sint32": F.TYPE_SINT32,
    "sint64": F.TYPE_SINT64,
}
LABELS = {
    "optional": F.LABEL_OPTIONAL,
    "required": F.LABEL_REQUIRED,
    "repeated": F.LABEL_REPEATED,
}
MAX_FIELD_NUMBER = 536870911  # `extensions N to max`


class ProtoError(Exception):
    pass


# ---------------------------------------------------------------------------------- tokens

TOKEN = re.compile(
    r"""
    (?P<ws>\s+)
  | (?P<line>//[^\n]*)
  | (?P<block>/\*.*?\*/)
  | (?P<string>"(?:[^"\\\n]|\\.)*"|'(?:[^'\\\n]|\\.)*')
  | (?P<number>-?(?:0[xX][0-9a-fA-F]+|\d+(?:\.\d+)?(?:[eE][+-]?\d+)?))
  | (?P<ident>\.?[A-Za-z_][A-Za-z_0-9]*(?:\.[A-Za-z_][A-Za-z_0-9]*)*)
  | (?P<sym>[{}\[\]();=,<>])
    """,
    re.VERBOSE | re.DOTALL,
)


def tokenize(text):
    """Returns (kind, value, line) triples with comments and white space dropped."""
    out = []
    pos = 0
    line = 1
    while pos < len(text):
        m = TOKEN.match(text, pos)
        if not m:
            raise ProtoError(f"line {line}: cannot read {text[pos:pos + 20]!r}")
        kind = m.lastgroup
        value = m.group()
        if kind not in ("ws", "line", "block"):
            out.append((kind, value, line))
        line += value.count("\n")
        pos = m.end()
    return out


# ---------------------------------------------------------------------------------- parser


class Parser:
    def __init__(self, tokens):
        self.t = tokens
        self.i = 0

    def peek(self):
        return self.t[self.i] if self.i < len(self.t) else ("eof", "", -1)

    def take(self, value=None, kind=None):
        tok = self.peek()
        if tok[0] == "eof":
            raise ProtoError("unexpected end of file")
        if (value is not None and tok[1] != value) or (kind is not None and tok[0] != kind):
            want = value if value is not None else kind
            raise ProtoError(f"line {tok[2]}: expected {want}, found {tok[1]!r}")
        self.i += 1
        return tok

    def string(self):
        raw = self.take(kind="string")[1]
        return raw[1:-1]

    def file(self):
        fd = {"syntax": None, "package": "", "options": {}, "messages": [], "enums": []}
        while self.peek()[0] != "eof":
            word = self.peek()[1]
            if word == "syntax":
                self.take()
                self.take("=")
                fd["syntax"] = self.string()
                self.take(";")
            elif word == "package":
                self.take()
                fd["package"] = self.take(kind="ident")[1]
                self.take(";")
            elif word == "option":
                self.take()
                name = self.take(kind="ident")[1]
                self.take("=")
                value = self.take()[1]
                self.take(";")
                if name == "java_package":
                    fd["options"][name] = value[1:-1]
                # every other file option is ignored: it does not change the wire format
            elif word == "message":
                fd["messages"].append(self.message())
            elif word == "enum":
                fd["enums"].append(self.enum())
            else:
                tok = self.peek()
                raise ProtoError(f"line {tok[2]}: unsupported top-level {tok[1]!r}")
        if fd["syntax"] != "proto2":
            raise ProtoError('only syntax = "proto2" is supported')
        return fd

    def message(self):
        self.take("message")
        msg = {
            "name": self.take(kind="ident")[1],
            "fields": [],
            "messages": [],
            "enums": [],
            "ranges": [],
        }
        self.take("{")
        while self.peek()[1] != "}":
            tok = self.peek()
            word = tok[1]
            if word == "message":
                msg["messages"].append(self.message())
            elif word == "enum":
                msg["enums"].append(self.enum())
            elif word in LABELS:
                msg["fields"].append(self.field())
            elif word == "extensions":
                self.take()
                msg["ranges"].extend(self.ranges())
            elif word == "option":
                self.take()
                self.take(kind="ident")
                self.take("=")
                self.take()
                self.take(";")
            else:
                raise ProtoError(f"line {tok[2]}: unsupported message element {word!r}")
        self.take("}")
        return msg

    def ranges(self):
        out = []
        while True:
            start = int(self.take(kind="number")[1])
            end = start
            if self.peek()[1] == "to":
                self.take("to")
                tok = self.take()
                end = MAX_FIELD_NUMBER if tok[1] == "max" else int(tok[1])
            out.append((start, end + 1))  # the descriptor's end is exclusive
            if self.peek()[1] == ",":
                self.take(",")
                continue
            break
        self.take(";")
        return out

    def field(self):
        label = self.take()[1]
        type_name = self.take(kind="ident")[1]
        if type_name in ("map", "group", "oneof"):
            raise ProtoError(f"unsupported field kind {type_name!r}")
        name = self.take(kind="ident")[1]
        self.take("=")
        number = int(self.take(kind="number")[1])
        field = {
            "label": label,
            "type": type_name,
            "name": name,
            "number": number,
            "default": None,
            "deprecated": False,
        }
        if self.peek()[1] == "[":
            self.options(field)
        self.take(";")
        return field

    def options(self, target):
        self.take("[")
        while True:
            name = self.take(kind="ident")[1]
            self.take("=")
            tok = self.take()
            if name == "default":
                value = tok[1][1:-1] if tok[0] == "string" else tok[1]
                target["default"] = value
            elif name == "deprecated":
                target["deprecated"] = tok[1] == "true"
            else:
                raise ProtoError(f"line {tok[2]}: unsupported option {name!r}")
            if self.peek()[1] == ",":
                self.take(",")
                continue
            break
        self.take("]")

    def enum(self):
        self.take("enum")
        enum = {"name": self.take(kind="ident")[1], "values": []}
        self.take("{")
        while self.peek()[1] != "}":
            if self.peek()[1] == "option":
                self.take()
                self.take(kind="ident")
                self.take("=")
                self.take()
                self.take(";")
                continue
            value = {
                "name": self.take(kind="ident")[1],
                "number": None,
                "deprecated": False,
                "default": None,
            }
            self.take("=")
            value["number"] = int(self.take(kind="number")[1])
            if self.peek()[1] == "[":
                self.options(value)
            self.take(";")
            enum["values"].append(value)
        self.take("}")
        return enum


# ---------------------------------------------------------------------------------- resolve


def collect_symbols(fd):
    """Maps every fully-qualified name (no leading dot) to "message" or "enum"."""
    symbols = {}

    def walk(scope, messages, enums):
        for e in enums:
            symbols[f"{scope}.{e['name']}" if scope else e["name"]] = "enum"
        for m in messages:
            full = f"{scope}.{m['name']}" if scope else m["name"]
            symbols[full] = "message"
            walk(full, m["messages"], m["enums"])

    walk(fd["package"], fd["messages"], fd["enums"])
    return symbols


def resolve(name, scope, symbols):
    """Resolves a type name the way protoc does: the first component is looked up in the
    innermost scope first and then outwards; the rest is looked up inside what it found."""
    if name.startswith("."):
        if name[1:] in symbols:
            return name[1:], symbols[name[1:]]
        raise ProtoError(f"unknown type {name}")
    first, _, rest = name.partition(".")
    parts = scope.split(".") if scope else []
    while True:
        prefix = ".".join(parts)
        head = f"{prefix}.{first}" if prefix else first
        if head in symbols:
            full = f"{head}.{rest}" if rest else head
            if full in symbols:
                return full, symbols[full]
            raise ProtoError(f"{name} resolves to {head}, which has no {rest}")
        if not parts:
            raise ProtoError(f"unknown type {name} in {scope or '<file>'}")
        parts.pop()


def json_name(name):
    """protoc's ToJsonName: drop each underscore and upper-case the letter after it."""
    out = []
    up = False
    for ch in name:
        if ch == "_":
            up = True
        elif up:
            out.append(ch.upper())
            up = False
        else:
            out.append(ch)
    return "".join(out)


def build_enum(e, out):
    out.name = e["name"]
    for v in e["values"]:
        ev = out.value.add()
        ev.name = v["name"]
        ev.number = v["number"]
        if v["deprecated"]:
            ev.options.deprecated = True


def build_message(m, scope, symbols, out):
    full = f"{scope}.{m['name']}" if scope else m["name"]
    out.name = m["name"]
    for f in m["fields"]:
        fp = out.field.add()
        fp.name = f["name"]
        fp.number = f["number"]
        fp.label = LABELS[f["label"]]
        if f["type"] in SCALARS:
            fp.type = SCALARS[f["type"]]
        else:
            resolved, kind = resolve(f["type"], full, symbols)
            fp.type = F.TYPE_MESSAGE if kind == "message" else F.TYPE_ENUM
            fp.type_name = "." + resolved
        if f["default"] is not None:
            fp.default_value = f["default"]
        fp.json_name = json_name(f["name"])
        if f["deprecated"]:
            fp.options.deprecated = True
    for nested in m["messages"]:
        build_message(nested, full, symbols, out.nested_type.add())
    for e in m["enums"]:
        build_enum(e, out.enum_type.add())
    for start, end in m["ranges"]:
        r = out.extension_range.add()
        r.start = start
        r.end = end


def build_set(fd, file_name):
    symbols = collect_symbols(fd)
    fds = descriptor_pb2.FileDescriptorSet()
    fp = fds.file.add()
    fp.name = file_name
    fp.package = fd["package"]
    for m in fd["messages"]:
        build_message(m, fd["package"], symbols, fp.message_type.add())
    for e in fd["enums"]:
        build_enum(e, fp.enum_type.add())
    if "java_package" in fd["options"]:
        fp.options.java_package = fd["options"]["java_package"]
    # protoc leaves `syntax` unset for proto2.
    return fds


# ---------------------------------------------------------------------------------- checks

LABEL_NAMES = {F.LABEL_OPTIONAL: "optional", F.LABEL_REQUIRED: "required", F.LABEL_REPEATED: "repeated"}
FIELD_RE = re.compile(
    r"^\s*(optional|required|repeated)\s+([A-Za-z_][\w.]*)\s+(\w+)\s*=\s*(\d+)\s*(?:\[([^\]]*)\])?\s*;"
)
ENUM_VALUE_RE = re.compile(r"^\s*([A-Z_][A-Z_0-9]*)\s*=\s*(-?\d+)\s*(?:\[[^\]]*\])?\s*;")
RANGE_RE = re.compile(r"^\s*extensions\s+(\d+)\s+to\s+(\d+|max)\s*;")
OPEN_RE = re.compile(r"^\s*(message|enum)\s+(\w+)\s*\{")


def logical_lines(text):
    """The lines of the text without comments and blank lines; a statement that the author
    wrapped over several lines (no `;`, `{` or `}` at the end) is joined into one."""
    pending = ""
    for raw in text.splitlines():
        line = raw.split("//", 1)[0].strip()
        if not line:
            continue
        pending = f"{pending} {line}".strip()
        if pending.endswith((";", "{", "}")):
            yield pending
            pending = ""
    if pending:
        raise ProtoError(f"regex pass: dangling text {pending!r}")


def regex_pass(text):
    """A second, independent reading of the .proto: one line at a time, a stack of open
    message and enum scopes, no tokenizer. Returns (messages, enums) as
    {full name: ...} where a message is {"fields": {name: (number, label, type, default)},
    "ranges": [(start, end_exclusive)]} and an enum is {value name: number}."""
    package = re.search(r"^package\s+([\w.]+)\s*;", text, re.M).group(1)
    messages, enums = {}, {}
    stack = []  # (kind, full name)
    for line in logical_lines(text):
        opened = OPEN_RE.match(line)
        if opened:
            kind, name = opened.groups()
            full = ".".join([package] + [n for _, n in stack] + [name])
            stack.append((kind, name))
            if kind == "message":
                messages[full] = {"fields": {}, "ranges": []}
            else:
                enums[full] = {}
            continue
        if line.strip() == "}":
            stack.pop()
            continue
        if not stack:
            continue
        kind, _ = stack[-1]
        full = ".".join([package] + [n for _, n in stack])
        if kind == "message":
            m = FIELD_RE.match(line)
            if m:
                label, typ, name, number, opts = m.groups()
                default = None
                if opts:
                    d = re.search(r"default\s*=\s*([^\s,\]]+)", opts)
                    default = d.group(1) if d else None
                messages[full]["fields"][name] = (int(number), label, typ, default)
                continue
            r = RANGE_RE.match(line)
            if r:
                start, end = r.groups()
                end = MAX_FIELD_NUMBER if end == "max" else int(end)
                messages[full]["ranges"].append((int(start), end + 1))
        else:
            v = ENUM_VALUE_RE.match(line)
            if v:
                enums[full][v.group(1)] = int(v.group(2))
    if stack:
        raise ProtoError("regex pass: unbalanced braces")
    return messages, enums


def walk_pool(pool, package):
    """Every message and enum descriptor of the package, nested ones included."""
    fd = pool.FindFileByName("gtfs-realtime.proto")
    msgs, enums = {}, {}

    def visit(m):
        msgs[m.full_name] = m
        for n in m.nested_types:
            visit(n)
        for e in m.enum_types:
            enums[e.full_name] = e

    for m in fd.message_types_by_name.values():
        visit(m)
    for e in fd.enum_types_by_name.values():
        enums[e.full_name] = e
    return msgs, enums


def fail(message):
    print(f"build-descriptor.py: CHECK FAILED: {message}", file=sys.stderr)
    sys.exit(1)


def check(blob, proto_text):
    fds = descriptor_pb2.FileDescriptorSet()
    fds.ParseFromString(blob)
    if len(fds.file) != 1:
        fail(f"expected one file in the set, found {len(fds.file)}")

    # 1. the set loads into a pool and the FeedMessage class can be built from it.
    pool = descriptor_pool.DescriptorPool()
    for f in fds.file:
        pool.Add(f)
    feed_desc = pool.FindMessageTypeByName("transit_realtime.FeedMessage")
    factory = message_factory.MessageFactory(pool)
    feed_cls = factory.GetPrototype(feed_desc)

    # 2. a small FeedMessage survives serialize and parse.
    feed = feed_cls()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.timestamp = 1700000000
    entity = feed.entity.add()
    entity.id = "bus-1"
    entity.vehicle.timestamp = 1699999995
    entity.vehicle.position.latitude = 51.5
    entity.vehicle.position.longitude = -0.125
    wire = feed.SerializeToString()
    back = feed_cls()
    back.ParseFromString(wire)
    if back != feed:
        fail("a FeedMessage did not survive serialize and parse")
    if (
        back.header.gtfs_realtime_version != "2.0"
        or back.header.timestamp != 1700000000
        or back.header.incrementality != 0  # the default, FULL_DATASET
        or len(back.entity) != 1
        or back.entity[0].id != "bus-1"
        or not back.entity[0].HasField("vehicle")
        or abs(back.entity[0].vehicle.position.latitude - 51.5) > 1e-6
    ):
        fail("the parsed FeedMessage does not carry what was written")

    # 3. field numbers, labels, types, defaults, enum values and ranges against the text.
    text_msgs, text_enums = regex_pass(proto_text)
    pool_msgs, pool_enums = walk_pool(pool, "transit_realtime")
    if set(text_msgs) != set(pool_msgs):
        fail(f"messages differ: {sorted(set(text_msgs) ^ set(pool_msgs))}")
    if set(text_enums) != set(pool_enums):
        fail(f"enums differ: {sorted(set(text_enums) ^ set(pool_enums))}")
    checked = 0
    for full, text in text_msgs.items():
        desc = pool_msgs[full]
        if set(text["fields"]) != set(desc.fields_by_name):
            fail(f"{full}: field names differ: {sorted(set(text['fields']) ^ set(desc.fields_by_name))}")
        for name, (number, label, typ, default) in text["fields"].items():
            fld = desc.fields_by_name[name]
            where = f"{full}.{name}"
            if fld.number != number:
                fail(f"{where}: number {fld.number}, the text says {number}")
            if LABEL_NAMES[fld.label] != label:
                fail(f"{where}: label {LABEL_NAMES[fld.label]}, the text says {label}")
            if typ in SCALARS:
                if fld.type != SCALARS[typ]:
                    fail(f"{where}: type {fld.type}, the text says {typ}")
            else:
                target = fld.message_type or fld.enum_type
                if target is None or not (
                    target.full_name == typ or target.full_name.endswith("." + typ)
                ):
                    fail(f"{where}: type {target and target.full_name}, the text says {typ}")
                want_kind = F.TYPE_MESSAGE if fld.message_type else F.TYPE_ENUM
                if fld.type != want_kind:
                    fail(f"{where}: type kind does not match its target")
            if default is not None:
                got = fld.default_value
                if fld.enum_type is not None:
                    got = fld.enum_type.values_by_number[got].name
                elif fld.type == F.TYPE_BOOL:
                    got = "true" if got else "false"
                if str(got) != default:
                    fail(f"{where}: default {got!r}, the text says {default}")
            elif fld.has_default_value:
                fail(f"{where}: has a default the text does not")
            checked += 1
        got_ranges = [tuple(r) for r in desc.extension_ranges]
        if got_ranges != text["ranges"]:
            fail(f"{full}: extension ranges {got_ranges}, the text says {text['ranges']}")
    for full, values in text_enums.items():
        got = {v.name: v.number for v in pool_enums[full].values}
        if got != values:
            fail(f"{full}: enum values differ")
    return len(text_msgs), len(text_enums), checked


def main():
    global OUT
    if len(sys.argv) != 2 or not Path(sys.argv[1]).is_dir():
        print("usage: build-descriptor.py <version folder, e.g. sources/gtfs-realtime/0.1.0>", file=sys.stderr)
        sys.exit(64)
    OUT = Path(sys.argv[1]).resolve() / "gtfs-realtime.pb"
    text = PROTO.read_text(encoding="utf-8")
    fd = Parser(tokenize(text)).file()
    fds = build_set(fd, PROTO.name)
    blob = fds.SerializeToString(deterministic=True)
    OUT.write_bytes(blob)
    messages, enums, fields = check(OUT.read_bytes(), text)
    print(
        f"wrote {OUT.name}: {len(blob)} bytes, {messages} messages, {enums} enums, "
        f"{fields} fields checked against {PROTO.name}"
    )


if __name__ == "__main__":
    try:
        main()
    except ProtoError as e:
        print(f"build-descriptor.py: {PROTO.name}: {e}", file=sys.stderr)
        sys.exit(1)
