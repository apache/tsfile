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
# -*- coding: utf-8 -*-
"""
Imports the Structured Text sources of the TsFile PLC writer (st/codesys/src and st/codesys/test)
into the open Codesys project.

Run inside Codesys: Tools > Scripting > Execute Script File... and choose this file, then choose
the directory st/codesys. The objects are created below the application in the folder TSF, with
one subfolder per source file (TSF/src/TSF_Bytes/..., TSF/test/TSF_TestMain/...). Objects that
already exist in these folders are replaced. export_sources.py writes them back.

Example programs in st/codesys/examples/<name>, if there are any (they may need additional
libraries), are imported only if the script's question is answered with Yes, into
TSF/examples/<name>/<file>/...

Source file format: complete IEC 61131-3 text, one or more of
  FUNCTION ... END_FUNCTION, FUNCTION_BLOCK ... END_FUNCTION_BLOCK, PROGRAM ... END_PROGRAM,
  TYPE ... END_TYPE (one type each), VAR_GLOBAL ... END_VAR (a global variable list, named
  after the file).
Comments and {attribute ...} pragmas directly before an object belong to that object.

Codesys scripting engine (IronPython 2.7).
"""
from __future__ import print_function

import io
import os
import re

FOLDER = "TSF"
PARTS = ("src", "test")

START = re.compile(r"^\s*(FUNCTION_BLOCK|FUNCTION|PROGRAM|TYPE|VAR_GLOBAL)\b(.*)$")
END = {
    "FUNCTION_BLOCK": "END_FUNCTION_BLOCK",
    "FUNCTION": "END_FUNCTION",
    "PROGRAM": "END_PROGRAM",
    "TYPE": "END_TYPE",
    "VAR_GLOBAL": "END_VAR",
}


class Unit(object):
    """One object of a source file."""

    def __init__(self, kind, name, lines):
        self.kind = kind
        self.name = name
        self.lines = lines

    def _split(self):
        """Index of the first implementation line: after the last END_VAR (END_VAR only occurs
        in declarations), or after the header line of a POU without variables."""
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
    """Splits a source file into units. Comments and pragmas before a unit belong to it."""
    try:
        with io.open(path, "r", encoding="utf-8") as f:
            text = f.read()
    except UnicodeDecodeError as e:
        raise Exception("%s is not a UTF-8 text file: %s" % (path, e))
    lines = text.replace("\r\n", "\n").split("\n")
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
            current = Unit(kind, name, pending + [line])
            pending = []
        else:
            current.lines.append(line)
            if line.strip().rstrip(";") == END[current.kind]:
                units.append(current)
                current = None
    if current is not None:
        raise Exception("%s: %s %s is not closed" % (path, current.kind, current.name))
    return units


def find_application(project):
    apps = [o for o in project.get_children(True) if o.is_application]
    if not apps:
        raise Exception("The project has no application")
    return apps[0]


def child_folder(parent, name):
    for c in parent.get_children(False):
        if c.get_name() == name and c.is_folder:
            return c
    parent.create_folder(name)
    for c in parent.get_children(False):
        if c.get_name() == name and c.is_folder:
            return c
    raise Exception("Cannot create folder " + name)


def remove_existing(folder, name):
    for c in folder.get_children(False):
        if c.get_name() == name:
            c.remove()


def create(folder, unit):
    remove_existing(folder, unit.name)
    if unit.kind == "TYPE":
        obj = folder.create_dut(unit.name, DutType.Structure)
        obj.textual_declaration.replace(unit.declaration())
    elif unit.kind == "VAR_GLOBAL":
        obj = folder.create_gvl(unit.name)
        obj.textual_declaration.replace(unit.declaration())
    else:
        pou_type = {
            "FUNCTION": PouType.Function,
            "FUNCTION_BLOCK": PouType.FunctionBlock,
            "PROGRAM": PouType.Program,
        }[unit.kind]
        if unit.kind == "FUNCTION":
            obj = folder.create_pou(unit.name, pou_type, None, "INT")
        else:
            obj = folder.create_pou(unit.name, pou_type)
        obj.textual_declaration.replace(unit.declaration())
        obj.textual_implementation.replace(unit.implementation())
    return obj


def import_directory(directory, part_folder):
    """Imports every .st file of directory into one subfolder per file; returns the count."""
    count = 0
    for file_name in sorted(os.listdir(directory)):
        # skip hidden files, e.g. the "._*.st" metadata files macOS writes on shared drives
        if file_name.startswith(".") or not file_name.endswith(".st"):
            continue
        file_folder = child_folder(part_folder, os.path.splitext(file_name)[0])
        for unit in parse(os.path.join(directory, file_name)):
            create(file_folder, unit)
            count += 1
    return count


def main():
    project = projects.primary
    if project is None:
        system.ui.error("Open a project first.")
        return
    base = system.ui.browse_directory_dialog("Choose the directory st/codesys")
    if not base:
        return
    app = find_application(project)
    root = child_folder(app, FOLDER)
    count = 0
    for part in PARTS:
        directory = os.path.join(base, part)
        if not os.path.isdir(directory):
            continue
        count += import_directory(directory, child_folder(root, part))
    examples = os.path.join(base, "examples")
    if os.path.isdir(examples):
        names = [n for n in sorted(os.listdir(examples))
                 if not n.startswith(".") and os.path.isdir(os.path.join(examples, n))]
        if names and system.ui.prompt(
                "Also import the examples (%s)? They may need additional libraries."
                % ", ".join(names),
                PromptChoice.YesNo, PromptResult.No) == PromptResult.Yes:
            examples_folder = child_folder(root, "examples")
            for name in names:
                count += import_directory(os.path.join(examples, name),
                                          child_folder(examples_folder, name))
    print("Imported %d objects into %s" % (count, FOLDER))
    system.ui.info("Imported %d objects into the folder %s." % (count, FOLDER))


main()
