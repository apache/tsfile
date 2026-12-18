#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
Generates the TwinCAT 3 files of the TsFile PLC writer from the Codesys sources.

    python3 st/twincat/tools/make_twincat.py            # writes st/twincat/build/
    python3 st/twincat/tools/make_twincat.py --check    # only checks, writes nothing

Reads st/codesys/src and st/codesys/test (one object per FUNCTION, FUNCTION_BLOCK, PROGRAM, TYPE
or VAR_GLOBAL, as st/codesys/tools/import_sources.py), replaces the objects that have a namesake
in st/twincat/src or st/twincat/test, and writes one file per object:

    build/src/*.TcPOU, *.TcDUT, *.TcGVL   the library
    build/test/...                        the test programs
    build/examples/<name>/...             the example programs of st/codesys/examples/<name>
                                          (they may need additional libraries)

Add them to a TwinCAT PLC project with Add > Existing Item (st/README.md). The object ids are
derived from the names, so files generated again replace the same objects. The Structured Text
is copied unchanged; build/ is not committed.

Plain Python 3, no packages.
"""
import argparse
import os
import re
import shutil
import sys
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
ST = os.path.normpath(os.path.join(HERE, "..", ".."))
CODESYS = os.path.join(ST, "codesys")
TWINCAT = os.path.join(ST, "twincat")
BUILD = os.path.join(TWINCAT, "build")
PARTS = ("src", "test")

PRODUCT_VERSION = "3.1.4024.0"
ID_NAMESPACE = uuid.UUID("6f0e6a5e-2b1c-4c55-9a52-7473662d7463")  # fixed: ids stay the same

START = re.compile(r"^\s*(FUNCTION_BLOCK|FUNCTION|PROGRAM|TYPE|VAR_GLOBAL)\b(.*)$")
END = {
    "FUNCTION_BLOCK": "END_FUNCTION_BLOCK",
    "FUNCTION": "END_FUNCTION",
    "PROGRAM": "END_PROGRAM",
    "TYPE": "END_TYPE",
    "VAR_GLOBAL": "END_VAR",
}


class Unit(object):
    """One object of a source file (the same split as the Codesys import script)."""

    def __init__(self, kind, name, lines, origin):
        self.kind = kind
        self.name = name
        self.lines = lines
        self.origin = origin

    def _split(self):
        split = None
        for i, line in enumerate(self.lines):
            if line.strip().startswith("END_VAR"):
                split = i + 1
        if split is None:
            for i, line in enumerate(self.lines):
                if START.match(line):
                    split = i + 1
                    break
        return split

    def declaration(self):
        if self.kind in ("TYPE", "VAR_GLOBAL"):
            return "\n".join(self.lines)
        return "\n".join(self.lines[:self._split()])

    def implementation(self):
        if self.kind in ("TYPE", "VAR_GLOBAL"):
            return ""
        # without the closing END_FUNCTION / END_FUNCTION_BLOCK / END_PROGRAM line
        return "\n".join(self.lines[self._split():-1]).strip("\n")


def parse(path):
    with open(path, "r", encoding="utf-8") as f:
        lines = f.read().replace("\r\n", "\n").split("\n")
    file_name = os.path.splitext(os.path.basename(path))[0]
    units = []
    pending = []
    current = None
    for line in lines:
        if current is None:
            m = START.match(line)
            if not m:
                pending.append(line)
                continue
            kind = m.group(1)
            if kind == "VAR_GLOBAL":
                name = file_name
            else:
                name = re.match(r"^(\w+)", m.group(2).strip()).group(1)
            while pending and not pending[0].strip():
                pending.pop(0)
            current = Unit(kind, name, pending + [line], path)
            pending = []
        else:
            current.lines.append(line)
            if line.strip().rstrip(";") == END[current.kind]:
                units.append(current)
                current = None
    if current is not None:
        raise SystemExit("%s: %s %s is not closed" % (path, current.kind, current.name))
    return units


def sources(base, part):
    directory = os.path.join(base, part)
    if not os.path.isdir(directory):
        return []
    units = []
    for file_name in sorted(os.listdir(directory)):
        if file_name.startswith(".") or not file_name.endswith(".st"):
            continue
        units.extend(parse(os.path.join(directory, file_name)))
    return units


def cdata(text):
    # "]]>" cannot appear inside CDATA: split it over two sections
    return "<![CDATA[" + text.replace("]]>", "]]]]><![CDATA[>") + "]]>"


def object_id(name):
    return "{" + str(uuid.uuid5(ID_NAMESPACE, name)) + "}"


def render(unit):
    head = '<?xml version="1.0" encoding="utf-8"?>\n<TcPlcObject Version="1.1.0.1" ProductVersion="%s">\n' \
        % PRODUCT_VERSION
    if unit.kind == "TYPE":
        body = '  <DUT Name="%s" Id="%s">\n    <Declaration>%s</Declaration>\n  </DUT>\n' % (
            unit.name, object_id(unit.name), cdata(unit.declaration()))
        ext = ".TcDUT"
    elif unit.kind == "VAR_GLOBAL":
        body = '  <GVL Name="%s" Id="%s">\n    <Declaration>%s</Declaration>\n  </GVL>\n' % (
            unit.name, object_id(unit.name), cdata(unit.declaration()))
        ext = ".TcGVL"
    else:
        body = ('  <POU Name="%s" Id="%s" SpecialFunc="None">\n'
                '    <Declaration>%s</Declaration>\n'
                '    <Implementation>\n'
                '      <ST>%s</ST>\n'
                '    </Implementation>\n'
                '  </POU>\n') % (unit.name, object_id(unit.name), cdata(unit.declaration()),
                                 cdata(unit.implementation()))
        ext = ".TcPOU"
    text = head + body + "</TcPlcObject>\n"
    return unit.name + ext, text.replace("\n", "\r\n")


def all_parts():
    """src, test and one part per example directory (examples/<name>)."""
    parts = list(PARTS)
    for base in (CODESYS, TWINCAT):
        examples = os.path.join(base, "examples")
        if os.path.isdir(examples):
            for name in sorted(os.listdir(examples)):
                part = "examples/" + name
                if not name.startswith(".") and os.path.isdir(os.path.join(examples, name)) \
                        and part not in parts:
                    parts.append(part)
    return parts


def build(check_only):
    problems = []
    plan = {}
    seen = {}
    parts = all_parts()
    for part in parts:
        units = sources(CODESYS, part)
        for u in units:
            if u.name in seen:
                problems.append("%s: %s is also defined in %s" % (u.origin, u.name, seen[u.name]))
            seen[u.name] = u.origin
        by_name = dict((u.name, u) for u in units)
        for r in sources(TWINCAT, part):
            original = by_name.get(r.name)
            if original is None:
                problems.append("%s: %s replaces nothing in st/codesys/%s" % (r.origin, r.name, part))
            elif original.kind != r.kind:
                problems.append("%s: %s is a %s, the Codesys one a %s" % (r.origin, r.name, r.kind,
                                                                        original.kind))
            else:
                by_name[r.name] = r
        plan[part] = [by_name[u.name] for u in units]
    if problems:
        for p in problems:
            print("error: " + p, file=sys.stderr)
        return 1
    replaced = sum(1 for part in parts for u in plan[part] if u.origin.startswith(TWINCAT))
    total = sum(len(plan[part]) for part in parts)
    if check_only:
        print("ok: %d objects, %d replaced for TwinCAT" % (total, replaced))
        return 0
    if os.path.isdir(BUILD):
        shutil.rmtree(BUILD)
    for part in parts:
        out = os.path.join(BUILD, part)
        os.makedirs(out)
        for u in plan[part]:
            file_name, text = render(u)
            with open(os.path.join(out, file_name), "w", encoding="utf-8", newline="") as f:
                f.write(text)
    print("wrote %d objects (%d replaced for TwinCAT) to %s" % (total, replaced, BUILD))
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__.strip().splitlines()[0])
    parser.add_argument("--check", action="store_true", help="check only, write nothing")
    args = parser.parse_args()
    sys.exit(build(args.check))


if __name__ == "__main__":
    main()
