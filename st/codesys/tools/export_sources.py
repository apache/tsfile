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
Writes the objects of the folder TSF of the open Codesys project back to the text sources in
st/codesys (the reverse of import_sources.py), so changes made in Codesys can be committed.

Run inside Codesys: Tools > Scripting > Execute Script File... and choose this file, then choose
the directory st/codesys. Each subfolder TSF/<part>/<file> becomes the file <part>/<file>.st,
with its objects in the order Codesys lists them. Objects directly in TSF/<part> go to a file of
their own name. Files are written with LF line endings.

Codesys scripting engine (IronPython 2.7).
"""
from __future__ import print_function

import io
import os

FOLDER = "TSF"
PARTS = ("src", "test")

END = {"FUNCTION_BLOCK": "END_FUNCTION_BLOCK", "FUNCTION": "END_FUNCTION", "PROGRAM": "END_PROGRAM"}


def find_application(project):
    apps = [o for o in project.get_children(True) if o.is_application]
    if not apps:
        raise Exception("The project has no application")
    return apps[0]


def child(parent, name):
    for c in parent.get_children(False):
        if c.get_name() == name:
            return c
    return None


def pou_kind(declaration):
    for line in declaration.split("\n"):
        word = line.strip().split(" ")[0] if line.strip() else ""
        if word in END:
            return word
    return None


def text_of(obj):
    """Complete IEC text of one object."""
    declaration = obj.textual_declaration.text.replace("\r\n", "\n").rstrip("\n")
    kind = pou_kind(declaration)
    if kind is None or not obj.has_textual_implementation:
        return declaration + "\n"
    body = obj.textual_implementation.text.replace("\r\n", "\n").strip("\n")
    return declaration + "\n" + body + "\n" + END[kind] + "\n"


def write(path, objects):
    text = "\n".join(text_of(o) for o in objects)
    with io.open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)


def main():
    project = projects.primary
    if project is None:
        system.ui.error("Open a project first.")
        return
    base = system.ui.browse_directory_dialog("Choose the directory st/codesys")
    if not base:
        return
    root = child(find_application(project), FOLDER)
    if root is None:
        system.ui.error("The application has no folder " + FOLDER)
        return
    files = 0
    for part in PARTS:
        part_folder = child(root, part)
        if part_folder is None:
            continue
        directory = os.path.join(base, part)
        if not os.path.isdir(directory):
            os.makedirs(directory)
        for c in part_folder.get_children(False):
            if c.is_folder:
                objects = list(c.get_children(False))
            else:
                objects = [c]
            if objects:
                write(os.path.join(directory, c.get_name() + ".st"), objects)
                files += 1
    print("Wrote %d files" % files)
    system.ui.info("Wrote %d source files to %s." % (files, base))


main()
