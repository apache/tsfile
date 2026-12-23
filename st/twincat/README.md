<!--

    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

        http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

-->
# TsFile PLC writer for Beckhoff TwinCAT 3

TwinCAT 3 compiles Codesys V3 Structured Text, so there is **no TwinCAT copy of the library**: the
sources are the ones in `../codesys/src` and `../codesys/test`. This directory holds only what
TwinCAT does differently, which is why `src/` and `test/` contain one file each:

| File | Replaces in `../codesys/` | Why |
|---|---|---|
| `src/TSF_Clock.st` | `TSF_NowMs` | clock from `F_GetSystemTime` (Tc2_System) instead of SysTimeRtc |
| `test/TSF_TestSys.st` | `TSF_TestNowNs`, `TSF_TestDump` | CPU counter instead of SysTimeCore; `FB_FileOpen`/`FB_FileWrite`/`FB_FileClose` (Tc2_System) instead of CAA File |

`tools/make_twincat.py` puts both together: it takes every object of the Codesys sources, swaps in
the objects of the same name from here, and writes one `.TcPOU`, `.TcDUT` or `.TcGVL` file per
object to `build/` (not committed). A change to the library is therefore made once, in
`../codesys/`, and reaches TwinCAT by running the script again.

## 1. Generate the TwinCAT files (command line, not in XAE)

The script is not run inside TwinCAT XAE: unlike Codesys, XAE (Visual Studio) has no Python
scripting. It is an ordinary Python 3 script (no packages needed) that runs on any PC with the
repository checkout, before the import:

- **Windows** (usually the engineering PC with XAE): install Python 3 from python.org (it brings
  the `py` launcher), open a command prompt in the repository root and run

      py st\twincat\tools\make_twincat.py

- **macOS / Linux**: in the repository root run

      python3 st/twincat/tools/make_twincat.py

  and copy `st/twincat/build/` to the engineering PC (a share or a USB stick).

The script prints `wrote <n> objects (<m> replaced for TwinCAT) to ...\st\twincat\build` (the
counts grow with the library). `--check` only checks that every file here replaces a Codesys object of the
same name and kind, and writes nothing. The script always deletes and rewrites `build/` as a whole.

Result:

    st/twincat/build/src/    TSF_Writer.TcPOU, TSF_Definition.TcDUT, TSF_Constants.TcGVL, ...
    st/twincat/build/test/   TSF_TestMain.TcPOU, TSF_TestVectors.TcGVL, TSF_TestDump.TcPOU, ...

## 2. Add the files to the PLC project (TwinCAT XAE)

1. Open the TwinCAT solution; in the Solution Explorer, under the PLC project (for example
   `PLC` → `Untitled1 Project`), right-click `POUs` → Add → New Folder `TSF`, and inside it two
   folders `src` and `test`.
2. Right-click `TSF/src` → Add → Existing Item..., go to `st/twincat/build/src`, select all files
   (Ctrl+A) and choose Open. XAE copies the files into the project directory; the originals in
   `build/` are no longer used. Do the same for `TSF/test` with `st/twincat/build/test` (leave this
   out for a production project without the tests).
3. Check that `References` contains **Tc2_System** (a standard PLC project does; otherwise
   right-click `References` → Add library → System → Tc2_System).
4. Build (right-click the PLC project → Build). There should be no errors; if there are, note the
   message texts (Error List window): they point to the Codesys source to fix.

To update after a change of the sources: run the script again, delete the folder `TSF` in the PLC
project and add the files again as in steps 1 and 2. Programs call the objects by name, so calls
elsewhere in the project are not affected.

## 3. Run the tests

In `MAIN` (PlcTask, 10 ms or slower):

    TSF_TestPlatform();
    TSF_TestMain();
    TSF_AlignedTest();

Activate the configuration, log in, start, and check `TSF_TestPlatform.Passed` = TRUE. Then set
`TSF_TestMain.Start` to TRUE (write value online) and watch `TSF_TestMain.Summary` until
`Finished`; all cases, including the 16 KB ones, must pass. Then do the same for the aligned
writer: set `TSF_AlignedTest.Start` to TRUE and watch `TSF_AlignedTest.Summary` until `Finished`;
all cases must pass (`Skipped` counts cases with more columns than `TSF_MAX_COLUMNS`, 0 with the
default of 16). Details of the results, the timing and
the dump of a failed case: `../README.md` ("Running the tests", "Diagnosing a failed test case").
