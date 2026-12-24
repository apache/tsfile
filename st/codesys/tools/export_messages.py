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
Writes the messages of the Codesys message window (all categories, e.g. the build messages) to
a text file, one message per line: severity, code, object, position, text.

Run inside Codesys after a build: Tools > Scripting > Execute Script File... and choose this
file, then choose a directory; the file messages.txt is written there.

If the scripting interface of the installed Codesys version differs, the file lists what the
script found instead (so the script can be adapted).

Codesys scripting engine (IronPython 2.7).
"""
from __future__ import print_function

import io
import os


def object_names(project):
    """Map object GUID (as text) -> path of names in the project tree."""
    names = {}

    def walk(obj, path):
        for child in obj.get_children(False):
            try:
                name = child.get_name(False)
            except Exception:
                name = "?"
            child_path = path + "/" + name if path else name
            try:
                names[str(child.guid)] = child_path
            except Exception:
                pass
            walk(child, child_path)

    walk(project, "")
    return names


def text(value):
    try:
        return u"%s" % value
    except Exception:
        return repr(value)


def main():
    project = projects.primary
    if project is None:
        system.ui.error("Open a project first.")
        return
    directory = system.ui.browse_directory_dialog("Choose the directory for messages.txt")
    if not directory:
        return
    out = []
    count = 0
    try:
        names = object_names(project)
        for category in system.get_message_categories(True):
            try:
                description = system.get_message_category_description(category)
            except Exception:
                description = text(category)
            # message objects (text, code, object, position) where the version offers them,
            # else the plain texts
            try:
                messages = system.get_message_objects(category)
                plain = False
            except Exception:
                messages = system.get_messages(category)
                plain = True
            if not messages:
                continue
            out.append(u"=== %s" % description)
            first = messages[0]
            if not plain and not hasattr(first, "text"):
                out.append(u"# attributes: %s" % u", ".join(
                    n for n in dir(first) if not n.startswith("_")))
            for m in messages:
                if plain or isinstance(m, basestring):
                    out.append(text(m))
                else:
                    try:
                        code = u"%s%s" % (text(getattr(m, "prefix", "")), text(getattr(m, "number", "")))
                        guid = text(getattr(m, "object_guid", ""))
                        out.append(u"%s\t%s\t%s\t%s/%s\t%s" % (
                            text(getattr(m, "severity", "")), code, names.get(guid, guid),
                            text(getattr(m, "position", "")), text(getattr(m, "position_offset", "")),
                            text(getattr(m, "text", ""))))
                    except Exception as e:
                        out.append(u"?\t%s\t(%s)" % (text(getattr(m, "text", m)), text(e)))
                count += 1
    except Exception as e:
        out.append(u"ERROR: %s" % text(e))
        out.append(u"system: %s" % u", ".join(n for n in dir(system) if not n.startswith("_")))
    path = os.path.join(directory, "messages.txt")
    with io.open(path, "w", encoding="utf-8") as f:
        f.write(u"\n".join(out) + u"\n")
    print("Wrote %d messages to %s" % (count, path))
    system.ui.info("Wrote %d messages to %s" % (count, path))


main()
