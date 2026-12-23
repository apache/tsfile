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
Reads the results of TSF_TestPlatform, TSF_TestMain and TSF_AlignedTest from the running PLC and writes them to
results.txt: the summary, the timing case, and one line per test case (failed cases first).

Run inside Codesys while logged in to the application: Tools > Scripting > Execute Script
File... and choose this file, then choose a directory for results.txt.

Codesys scripting engine (IronPython 2.7).
"""
from __future__ import print_function

import io
import os

FIELDS = ("Name", "Ran", "Passed", "FirstBadStep", "BadField", "Expected", "Got",
          "FirstBadWindow", "FirstBadByte", "MsgLength", "SampleCount", "RejectedCount")


def find_application(project):
    for obj in project.get_children(True):
        try:
            if obj.is_application:
                return obj
        except Exception:
            pass
    return None


def main():
    project = projects.primary
    if project is None:
        system.ui.error("Open a project first.")
        return
    app = find_application(project)
    if app is None:
        system.ui.error("No application found.")
        return
    online_app = online.create_online_application(app)
    if not online_app.is_logged_in:
        system.ui.error("Log in to the application first.")
        return
    directory = system.ui.browse_directory_dialog("Choose the directory for results.txt")
    if not directory:
        return

    def read(expression):
        try:
            return u"%s" % online_app.read_value(expression)
        except Exception as e:
            return u"<%s>" % e

    def count(constant, default):
        # values come with their type, e.g. INT#28; constants may not be readable online, then
        # the counts of the current vectors apply (StVectorsTest and StAlignedVectorsTest keep
        # these defaults in step with the vectors)
        try:
            return int(read(constant).split("#")[-1])
        except ValueError:
            return default

    out = []
    for name in ("Finished", "Passed", "FailedCheck", "NowMs"):
        out.append(u"TSF_TestPlatform.%s = %s" % (name, read("TSF_TestPlatform." + name)))
    for name in ("Finished", "Passed", "Failed"):
        out.append(u"Summary.%s = %s" % (name, read("TSF_TestMain.Summary." + name)))
    out.append(u"WriterSize = %s" % read("TSF_TestMain.WriterSize"))
    for name in ("DumpCase", "DumpRecording", "DumpDone", "DumpError"):
        out.append(u"%s = %s" % (name, read("TSF_TestMain." + name)))
    for name in FIELDS + ("MaxAppendUsEmpty", "MaxAppendUsFull", "AvgAppendUsEmpty",
                          "AvgAppendUsFull", "PeakAppendUsEmpty", "PeakAppendUsFull"):
        out.append(u"Timing.%s = %s" % (name, read("TSF_TestMain.Timing." + name)))

    # one read per call over the PLC connection is slow: read Passed of every case first, the
    # details only of the failed cases
    out.append(u"")
    out.append(u"case\t" + u"\t".join(FIELDS))
    passed = []
    for array, n in (("Results", count("TSF_TestVectors.CASE_COUNT", 40)),
                     ("RecResults", count("TSF_TestVectors.REC_COUNT", 32))):
        for i in range(1, n + 1):
            prefix = u"TSF_TestMain.%s[%d]." % (array, i)
            if read(prefix + "Passed").upper() == u"TRUE":
                passed.append(u"%s[%d]" % (array, i))
            else:
                values = [read(prefix + f) for f in FIELDS]
                out.append(u"%s[%d]\t%s" % (array, i, u"\t".join(values)))
    out.append(u"")
    out.append(u"passed: " + u", ".join(passed))

    # aligned writer
    out.append(u"")
    for name in ("Finished", "Passed", "Failed", "Skipped"):
        out.append(u"Aligned.Summary.%s = %s" % (name, read("TSF_AlignedTest.Summary." + name)))
    out.append(u"Aligned.WriterSize = %s" % read("TSF_AlignedTest.WriterSize"))
    out.append(u"aligned case\t" + u"\t".join(FIELDS))
    passed = []
    skipped = []
    n = count("TSF_AlignedTestVectors.STEP_CASE_COUNT", 24)
    for i in range(1, n + 1):
        prefix = u"TSF_AlignedTest.StepResults[%d]." % i
        if read(prefix + "Passed").upper() == u"TRUE":
            passed.append(u"AlignedSteps[%d]" % i)
        elif read(prefix + "Skipped").upper() == u"TRUE":
            # more columns than TSF_MAX_COLUMNS: neither passed nor failed
            skipped.append(u"AlignedSteps[%d]" % i)
        else:
            values = [read(prefix + f) for f in FIELDS]
            out.append(u"AlignedSteps[%d]\t%s" % (i, u"\t".join(values)))
    n = count("TSF_AlignedTestVectors.CASE_COUNT", 10)
    for i in range(1, n + 1):
        prefix = u"TSF_AlignedTest.Results[%d]." % i
        name = read(prefix + "Name")
        if name.strip("'") == u"a_fill_16k":
            if read(prefix + "TimingMeasured").upper() != u"TRUE":
                out.append(u"a_fill_16k timing not measured (fewer than 10 accepted rows)")
            for f in ("MaxAppendUsEmpty", "MaxAppendUsFull", "AvgAppendUsEmpty", "AvgAppendUsFull",
                      "PeakAppendUsEmpty", "PeakAppendUsFull"):
                out.append(u"a_fill_16k.%s = %s" % (f, read(prefix + f)))
        if read(prefix + "Passed").upper() == u"TRUE":
            passed.append(u"Aligned[%d]" % i)
        elif read(prefix + "Skipped").upper() == u"TRUE":
            skipped.append(u"Aligned[%d]" % i)
        else:
            values = [read(prefix + f) for f in FIELDS]
            out.append(u"Aligned[%d]\t%s" % (i, u"\t".join(values)))
    out.append(u"aligned passed: " + u", ".join(passed))
    out.append(u"aligned skipped (more columns than TSF_MAX_COLUMNS): " + u", ".join(skipped))

    path = os.path.join(directory, "results.txt")
    with io.open(path, "w", encoding="utf-8") as f:
        f.write(u"\n".join(out) + u"\n")
    print("Wrote %s" % path)
    system.ui.info("Wrote %s" % path)


main()
