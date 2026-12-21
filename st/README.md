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

# TsFile writer for PLCs (Structured Text / SCL)

A PLC library that records time series directly as a valid TsFile in a memory block, so the block
can be sent unchanged. It implements a write-only TsFile subset;
the Java reference writer is the executable model and the source of the
expected test results.

| Directory | Platform |
|---|---|
| `codesys/` | Codesys V3.5, Structured Text (`src/` library, `test/` test programs, `tools/` import/export scripts) |
| `siemens/` | TIA Portal SCL for S7-1500 and S7-1200 (`src/`, `src/s7-1500/` S7-1500-only helpers, `test/`) |
| `twincat/` | Beckhoff TwinCAT 3: no copy of the library; `tools/make_twincat.py` generates the TwinCAT files from `codesys/`. `src/` and `test/` hold only the objects TwinCAT replaces (see `twincat/README.md`) |

## Importing into Codesys

Tested with CODESYS 3.5.21.50 on a WAGO 750-8212 PFC200 G2.

1. Add the libraries in the Library Manager: **SysTimeRtc** (the library needs it for `TSF_NowMs`)
   and, for the test programs only, **SysTimeCore** (timer) and **CAA File** (dumps of messages).
2. Tools → Scripting → Execute Script File → `codesys/tools/import_sources.py`, then choose the
   directory `st/codesys`. The script imports `src/*.st` and `test/*.st` into the folder `TSF`
   (objects with the same name are replaced; hidden files such as macOS `._*` are skipped).
   To leave out the tests, delete the test objects afterwards or import from a copy without `test/`.
3. Build. Codesys compiles an object fully only when a task calls it, so errors in unused code show
   up first when a program uses it.
4. Edits made in Codesys go back to the text files with `codesys/tools/export_sources.py`.

Two more scripts help when the message window or online view is hard to copy from:
`codesys/tools/export_messages.py` writes the build messages to `messages.txt`, and
`codesys/tools/export_results.py` (logged in) writes the test results to `results.txt`.

Codesys reserves the IL operators and standard function names (`S`, `R`, `ST`, `LD`, `MAX`, `LEN`,
`LEFT`, `XOR`, `STEP`, `BIT`, ...) case-insensitively, also as variable and field names. Programs
using the library run into the same rule.

## Importing into TwinCAT 3

TwinCAT 3 compiles Codesys V3 Structured Text, so it uses the Codesys sources; only the clock
(`TSF_NowMs`), the test timer (`TSF_TestNowNs`) and the test dump (`TSF_TestDump`) have TwinCAT
versions in `twincat/src` and `twincat/test` (Tc2_System instead of SysTimeRtc, SysTimeCore and CAA
File). TwinCAT reads its own file format, which a script generates (Python 3, no packages).
Step by step, with menu paths: `twincat/README.md`.

1. On the command line, not in XAE (which has no Python scripting):
   `python3 st/twincat/tools/make_twincat.py` (Windows: `py st\twincat\tools\make_twincat.py`).
   It writes one `.TcPOU`, `.TcDUT` or `.TcGVL` file per object to `st/twincat/build/src` (the library) and `st/twincat/build/test`
   (the test programs); `--check` only checks that every TwinCAT version replaces a Codesys object
   of the same name and kind. `build/` is not committed; generate it again after every change of
   the sources.
2. In the PLC project: add a folder `TSF` (and below it `src` and `test`), then on each folder
   Add → Existing Item(s), select all files of the matching `build/` directory. TwinCAT copies the
   files into the project. To leave out the tests, add `build/src` only.
3. The library needs **Tc2_System**, which a standard PLC project already references.
4. Build. To update, delete the folder `TSF` in the project and add the files again (programs
   refer to the objects by name, so calls elsewhere in the project are not affected).

The generated files declare TwinCAT 3.1.4024; newer builds open them and may convert them on save.


The sources are TIA Portal external source files: `.udt` (data types), `.scl` (functions and
function blocks), `.db` (data blocks). In the project tree under the CPU: External source files →
Add new external file, select the files, then right-click each → Generate blocks from source.
Generate them in dependency order; a source may hold several blocks.

Platform gate (first step on a new CPU):

1. `siemens/src/TSF_Int64.udt`
2. `siemens/src/TSF_Int64.scl`
3. `siemens/src/TSF_FloatBits.scl`
4. `siemens/src/TSF_Clock.scl`
5. `siemens/test/TSF_TestPlatform.scl`, then call an instance of `TSF_TestPlatform` from OB1 and
   watch `Passed` and `FailedCheck` (the check numbers are in the source).

On an S7-1500, `siemens/src/s7-1500/TSF_LIntHelpers.scl` converts between `LInt` and `TSF_Int64`;
leave it out on an S7-1200.

The writer, after the gate sources (1-4):

5. `siemens/src/TSF_Types.udt` (all writer data types in one source)
6. `siemens/src/TSF_Bytes.scl`
7. `siemens/src/TSF_Names.scl`
8. `siemens/src/TSF_Statistics.scl`
9. `siemens/src/TSF_Layout.scl`
10. `siemens/src/TSF_Ts2Diff.scl`, `siemens/src/TSF_Gorilla.scl`, `siemens/src/TSF_RleBoolean.scl`
11. `siemens/src/TSF_Writer.scl`

Its tests, after the writer:

12. `siemens/test/TSF_TestTypes.udt`
13. `siemens/test/TSF_TestVectors.db` (generated; about 20 KB of work memory)
14. `siemens/test/TSF_Crc32.scl`, `siemens/test/TSF_TestPatterns.scl`
15. `siemens/test/TSF_TestMain.scl`, then call an instance of `TSF_TestMain` from OB1 (see
    "Running the tests").

The aligned writer (one writer per device, up to 16 measurements) is optional: after the writer
(11), `siemens/src/TSF_AlignedLayout.scl`, then `siemens/src/TSF_Aligned.scl`; its data types are
in `TSF_Types.udt`. Its tests, after the writer's tests (12-15):
`siemens/test/TSF_AlignedTestVectors.db` (generated), then `siemens/test/TSF_AlignedTest.scl`,
and call an instance of `TSF_AlignedTest` from OB1.

All blocks use optimised access. TIA external sources cannot declare global constants, so the
library writes its numbers out (data types 0-4, states 0-3, results in "Error numbers" below).

The gate runs once, in the first cycle after RUN, and sets `Finished`; to run it again, modify
`Finished` to FALSE or do STOP → RUN. Check 13 compares the CPU clock with 2025–2100: an S7-1200
has no clock battery and starts at an old date after a longer power-off, so set the time (Online &
Diagnostics → Set time) or, for real use, synchronise the CPU by NTP; every timestamp the writer
records comes from this clock.


## Using the writer

One writer per series: a `TSF_Writer` instance (the state, 368 bytes on the PFC200) and a byte
array that holds the message. The writer records directly into the array; nothing is allocated,
and no recorded data is copied or moved. All functions return a `WORD` result (`TSF_OK` = 0, else an error number) and
take the writer and the block as `VAR_IN_OUT`.

```
PROGRAM RecordTemperature
VAR
    Writer : TSF_Writer;
    Block : ARRAY[0..8191] OF BYTE;
    Definition : TSF_Definition := (DevicePath := 'root.plant.line1', Measurement := 'temp',
                                    DataType := TSF_DOUBLE);
    Temperature : LREAL;
    Result : WORD;
    Sending : BOOL;
    SendOk : BOOL;
    SendError : BOOL;
END_VAR

IF Writer.State = TSF_UNINITIALISED THEN
    Result := TSF_Init(Writer, Block, Definition);    (* once; refuses a bad definition or block *)
END_IF

(* every cycle (or whenever a sample is due): record one sample *)
Result := TSF_AppendLReal(Writer, Block, TSF_NowMs(), Temperature);
(* TSF_E_REJECTED_FULL / _BUSY / _TIME_ORDER: the sample is dropped and counted in
   Writer.RejectedCount; the writer itself stays fine *)

(* when full (or on a timer): close the message and hand it to the transport *)
IF Writer.Full AND Writer.State = TSF_RECORDING THEN
    Result := TSF_Prepare(Writer, Block);
END_IF
IF Writer.State = TSF_PREPARED AND NOT Sending THEN
    Result := TSF_Lock(Writer, Block);                (* the message must not change now *)
    Sending := TRUE;
    (* send Block[SegStart[i] .. SegStart[i] + SegLength[i] - 1] for i = 1..3, in order;
       together they are Writer.MsgLength bytes, a complete TsFile *)
END_IF
IF Sending AND SendOk THEN
    Result := TSF_Release(Writer, Block);             (* empty again, recording continues *)
    Sending := FALSE;
ELSIF Sending AND SendError THEN
    Result := TSF_Unlock(Writer, Block);              (* message kept, send it again *)
    Sending := FALSE;
END_IF
```

Rules:

- `State`: `TSF_UNINITIALISED` (0), `TSF_RECORDING` (1), `TSF_PREPARED` (2), `TSF_LOCKED` (3).
  `Busy` is TRUE in Prepared and Locked; appends are then rejected and counted, so the block is
  not written while the message is copied or sent.
- Lifecycle: `TSF_Prepare` closes the message (Recording → Prepared); `TSF_Lock` marks it as in
  use by whatever copies or sends it (Prepared → Locked); `TSF_Release` empties the block after
  the message was delivered (Locked → Recording, `Done` set); `TSF_Unlock` returns the same
  message to Prepared, for another attempt (Error and ErrorID are not changed). Init starts over
  in any state but Locked: a locked writer refuses it with `16#810C` and keeps its message, so
  release or unlock it first. The writer knows
  nothing about the transport; what the program does between lock and release is its own
  business, and it keeps its own error information.
- The message starts a few bytes into the block: the prepare writes the size fields of the head
  in their shortest form, as the standard writer does, and the head is moved so that it ends
  where the recorded data begins. Always use `SegStart`/`SegLength` (or `TSF_CopyMessage`), never
  offset 0.
- Names: path levels and measurement names may contain ASCII letters, digits and `_` (1–63
  bytes per device id segment and name), the path starts with `root.` and has at least three
  levels. Every level after `root` and every measurement must also be read as an identifier by
  the standard TsFile path parser (`PathLexer`/`PathParser`, Apache TsFile `develop` 42168eae):
  not digits only (`123`), not a number with an exponent (`1e5`, `12E3`), and not `root`, `time`
  or `timestamp` in any letter case. `d1`, `_1`, `1d`, `10ms` and `1e5d` are fine. A refused path
  gives `16#8103`, a refused measurement or column name `16#8104`.
- The program reads the writer's fields (`State`, `Busy`, `Done`, `Error`, `ErrorID`, `FillLevel`,
  `Full`, `SampleCount`, `RejectedCount`, `TimeOrderCount`, `SegStart`, `SegLength`, `MsgLength`)
  but never writes them or the block.
- Timestamps are milliseconds since 1970 (UTC); `TSF_NowMs()` reads the PLC clock. Samples with a
  timestamp not after the previous one are rejected (`TSF_E_REJECTED_TIME_ORDER`) and counted in
  `TimeOrderCount` as well as `RejectedCount`, so a clock that was set back (for example by a time
  synchronisation) can be told apart from samples lost to a full or busy writer. The check covers
  the current message only: after a release the next message accepts any time. A program that
  wants to drop the samples until time passes the last recorded one again keeps that time itself
  and compares before the append; to keep recording at once instead, it can prepare the message
  and append the refused sample first to the next one, as it does for a sample rejected as full.
  Both counts start at 0 with init.
- Every call does all its work at once and never waits; several calls per cycle are fine, but one
  writer belongs to one task.
- `TSF_Definition`: `TimeBlockSize` (automatic), `TimeAreaShare` (share of the block for the
  timestamps, default per type) and `MaxMessageSize` (use only part of the block, for a transport
  with a size limit) can stay 0 for the defaults; see "Choosing settings" below.

On Siemens (SCL) the functions have the same names and take the writer and the block as InOut
parameters, called with named parameters. Timestamps and INT64 values are `"TSF_Int64"` (two
`DWord` halves, `Hi` and `Lo`), since an S7-1200 has no 64-bit integers; `TSF_NowMs()` reads the
CPU's system time (UTC) and on an S7-1500 `TSF_FromLInt` / `TSF_ToLInt` convert from and to `LInt`.
The INT64 append is `TSF_AppendInt64`. A static part of an FB:

```
VAR
   Writer : "TSF_Writer";
   Block : Array[0..4095] of Byte;
   Definition : "TSF_Definition";
   Temperature : LReal;
   Result : Word;
END_VAR

IF #Writer.State = 0 THEN   // uninitialised
    #Definition.DevicePath := 'root.plant.line1';
    #Definition.Measurement := 'temp';
    #Definition.DataType := 4;   // DOUBLE
    #Result := "TSF_Init"(Definition := #Definition, Writer := #Writer, Block := #Block);
END_IF;
#Result := "TSF_AppendLReal"(Timestamp := "TSF_NowMs"(), Value := #Temperature,
                             Writer := #Writer, Block := #Block);
IF #Writer.Full AND #Writer.State = 1 THEN
    #Result := "TSF_Prepare"(Writer := #Writer, Block := #Block);
END_IF;
// then "TSF_Lock", "TSF_Release" or "TSF_Unlock" as in the Codesys example
```

Data type codes: 0 BOOLEAN, 1 INT32, 2 INT64, 3 FLOAT, 4 DOUBLE. States: 0 uninitialised,
1 recording, 2 prepared, 3 locked.

## Several measurements of one device: the aligned writer

`TSF_AlignedWriter` records rows of one device: a timestamp and up to 16 measurements, each of
its own data type. The message is one TsFile with one aligned device (one time column, one value
column per measurement); a measurement not set in a row is missing (null) at that timestamp. Use
it instead of several single-series writers when the values are sampled together:

- **One timestamp per row** instead of one per series. With irregular timestamps (jitter, on
  change) this is where the room goes: 4 DOUBLE values in one 16 KB aligned block held 175 % of the
  rows of four 4 KB single-series blocks with ±3 ms jitter; with regular timestamps, which cost
  little anyway, 115 %.
- **One writer, one message, one transport** per device, and the rows stay together at the
  receiver (an aligned device in IoTDB).
- Missing values cost one bit (the column's bitmap); a measurement that is never set in a message
  is written as an empty column.

Use single-series writers for values sampled at different rates or by different tasks.

```
PROGRAM RecordLine
VAR
    Writer : TSF_AlignedWriter;
    Block : ARRAY[0..16383] OF BYTE;
    Definition : TSF_AlignedDefinition;
    Temperature : LREAL;
    SensorOk : BOOL;
    Count : DINT;
    ValveOpen : BOOL;
    Result : WORD;
END_VAR

IF Writer.State = TSF_UNINITIALISED THEN
    Definition.DevicePath := 'root.plant.line1';
    Definition.ColumnCount := 3;
    Definition.Name[1] := 'temp';   Definition.DataType[1] := TSF_DOUBLE;
    Definition.Name[2] := 'count';  Definition.DataType[2] := TSF_INT32;
    Definition.Name[3] := 'valve';  Definition.DataType[3] := TSF_BOOLEAN;
    Result := TSF_AlignedInit(Writer, Block, Definition);
END_IF
(* one row: set the values present in it, then append *)
IF SensorOk THEN
    Result := TSF_AlignedSetLReal(Writer, Block, 1, Temperature);
END_IF
Result := TSF_AlignedSetDInt(Writer, Block, 2, Count);
Result := TSF_AlignedSetBool(Writer, Block, 3, ValveOpen);
Result := TSF_AlignedAppendRow(Writer, Block, TSF_NowMs());
(* the lifecycle as with TSF_Writer: TSF_AlignedPrepare, TSF_AlignedLock, TSF_AlignedUnlock,
   TSF_AlignedRelease; the message is Writer.SegCount segments (SegStart/SegLength), or one
   piece with TSF_AlignedCopyMessage *)
```

- **Set**: `TSF_AlignedSetBool`, `...SetDInt`, `...SetLInt` (SCL: `TSF_AlignedSetInt64` with a
  `TSF_Int64`), `...SetReal`, `...SetLReal`, by column number 1..`ColumnCount`; the function must
  match the column's data type. Setting a column twice keeps the last value. A refused set
  (busy, bad column, wrong type) changes nothing.
- **Append**: `TSF_AlignedAppendRow` records the staged values at the timestamp, or rejects the
  whole row (busy, no value set, timestamp not after the last one, full: the row limit, the time
  area or the area of any value in the row); the staged values are cleared either way. As with
  `TSF_Writer`, `Full` is set by the first row that does not fit; keep that row and append it
  first after `TSF_AlignedRelease`, if it matters.
- **Status**: as `TSF_Writer` (`SampleCount` = rows); `FillLevel` is the largest share of the
  time area, a value area or the row limit.
- **Order**: columns are written in name order in the file end, whatever their numbers.

**Sizing.** The block holds the file start, the time area, per column its head, its bitmap and its
value area, and the reserved file end. The space after the fixed parts is shared:

- **Row limit** `MaxRows` (0 = automatic: 8 × space / (2 + 5 × columns)) sets the bitmap size.
  The automatic limit was evaluated on mixes of 2, 4 and 8 columns of all types, blocks of 2 to
  64 KiB, values that change once a minute and random values: there it reaches at least 68 % of
  the best limit. Highly compressible data needs fewer bytes per row than the rule assumes, and the
  automatic limit fills the block well under half (46 % for eight BOOLEAN columns changing once a
  minute in 16 KiB, 46 % to 95 % for constant integers and rarely changing FLOAT values). Set it
  when the data is known: from a recording (the rows a block accepted with a high limit, less a
  margin), up to twice the automatic value for slowly changing values, about half for noisy ones.
- **Weights**: the rest is split between the time area (`TimeWeight`, default 12) and the value
  areas (`Weight[i]`, default BOOLEAN 4, INT32 12, INT64 18, FLOAT 8, DOUBLE 8) in proportion.
  Give a noisy column more weight than a slowly changing one.
- **Block size** `TimeBlockSize` (0 = automatic) applies to the time stream and every INT32/INT64
  column: automatically per stream, the largest of 128, 64, 32, 16, 8 whose open block takes at
  most half of that stream's area.

Measured with the Java reference writer (8 columns: 2 each of BOOLEAN, INT32, INT64, DOUBLE; rows
with the automatic / the best row limit):

| Block | Typical values | Noisy values |
|---|---|---|
| 4 KB | 151 / 186 | 25 / 31 |
| 16 KB | 2,923 / 2,923 | 125 / 153 |
| 64 KB | 12,329 / 15,768 | 527 / 645 |

**Cycle time.** A row costs about one append per value set plus one for the timestamp. The
longest row is the one that closes blocks: without missing values the INT32/INT64 columns close
their blocks in the same row as the time column, so it packs up to (1 + number of INT32/INT64
columns) blocks. Not measured on the PLCs yet; budget the single-series figures below per packed
block.

**IoTDB.** A message is an aligned device; loaded into IoTDB, it creates the device as aligned
(`SHOW DEVICES` reports `IsAligned` true, and `SELECT` returns null where a row had no value). Load
it into a device that does not exist yet or is aligned already. For a device that already exists
as non-aligned, IoTDB does not refuse the message: the direct load fails (status 609, logged as a
warning) and IoTDB falls back to converting the file into inserts, so the rows arrive, but the
device stays non-aligned, new measurements are created non-aligned, and the load takes the slower
path. Nothing goes to the failed directory. Create the device as aligned, or let the first message
create it.

## Codesys, TwinCAT and Siemens: intended differences

The Codesys library (also used by TwinCAT) and the Siemens library write the same bytes (the same
test vectors pass on both), check in the same order and have the same public functions, results
and writer fields. They differ where the platforms differ:

- **TwinCAT** is not a third library: it compiles the Codesys sources, with its own versions of
  only `TSF_NowMs`, `TSF_TestNowNs` and `TSF_TestDump` ("Importing into TwinCAT 3"). Everything
  below about Codesys applies to TwinCAT too.
- **64-bit values**: Codesys uses `LINT`/`LWORD`; Siemens uses `"TSF_Int64"` (two `DWord` halves,
  `TSF_Int64.scl`), since an S7-1200 has no 64-bit integers. Hence `TSF_AppendInt64` instead of
  `TSF_AppendLInt`, and `TSF_FromLInt` / `TSF_ToLInt` on an S7-1500.
- **Float bits**: Codesys overlays `REAL`/`LREAL` with a union (`TSF_RealBits`, `TSF_LRealBits`);
  Siemens converts with `Serialize`/`Deserialize` (`TSF_FloatBits.scl`).
- **Constants**: TIA external sources cannot declare global constants, so there is no
  `TSF_Constants`; the numbers are written out with comments (codes in "Error numbers" below).
- **Types**: one source `TSF_Types.udt`. The Siemens stream and statistics states have extra
  internal fields (`HeaderLen`, `RawLen`, `MaxDelta`; the GORILLA plan; `MinIsNaN`, `SumIsNaN`;
  FLOAT statistics as `Real` in `MinR`..`LastR`); `TSF_ClearWriter` sets every field, since
  temporaries have no reliable start value.
- **Speed**: an FC call costs microseconds on an S7, so the Siemens append path does its work
  inline (TS_2DIFF tracks the largest delta and packs a block in one pass; GORILLA measures a value
  once in `TSF_GFits`); helpers such as `TSF_T2Wrap`, `TSF_GBitsFor` or `TSF_StatsTime` exist only
  in Codesys.
- **NaN**: the Siemens statistics decide NaN on the bits and never compare or convert a NaN, so
  the bytes do not depend on the CPU's floating-point unit.
- **Names**: TIA reserves `Name`, so the column names of `TSF_AlignedDefinition` are
  `Measurement[1..16]` on Siemens (`Name[1..16]` in Codesys). FC `String` parameters take no
  length other than 254 (`TSF_CheckMeasurement` takes `Text : String`).
- **Tests**: Siemens runs the 4 KB cases only (no 16 KB block), one step per cycle, the timing case
  on the 4 KB block with `RUNTIME` over the first and last 100 samples, a CRC-32 with a 4-bit table;
  the results stay in the instance DB of `TSF_TestMain` (no dump to a file).

## Memory per series and timing

Latest run per test platform (2026-12-14).

| | Beckhoff CX9240 | WAGO PFC200 G2 | Siemens S7-1511-1 PN | Siemens S7-1212C G2 | Siemens S7-1212C G1 |
|---|---|---|---|---|---|
| **Environment** | TwinCAT 3.1.4026.21 | CODESYS 3.5.21.50 | TIA V21, FW 4.1 | TIA V21 | TIA V21, FW 4.6 |
| **Library source** | Codesys (generated) | Codesys | Siemens SCL | Siemens SCL | Siemens SCL |
| **Platform check** | 10/10 | 10/10 | 13/13 | 13/13 | 13/13 |
| **Cases passed / failed** | **60 / 0** | **60 / 0** | **58 / 0** | **58 / 0** | not run yet |
| **Dump to file** | works | works | – (no file system) | – | – |
| **Average append, empty / full** | 3.6 / 3.9 µs | 10.8 / 11.6 µs | 32.5 / 32.6 µs | 120.0 / 121.0 µs | – |
| **Longest append, empty / full** | 67.6 / 67.9 µs | 188.4 / 190.2 µs | 50.8 / 50.2 µs | 178.5 / 178.1 µs | – |
| **Raw peak, empty / full** | 75 / 75 µs | 1783 / 1534 µs | 63 / 262 µs | 244 / 523 µs | – |
| **Longest append full ≤ 2× empty** | met (1.00) | met (1.01) | met (0.99) | met (1.00) | – |
| **`TSF_Writer` size** | 368 bytes | 368 bytes | not measured | not measured | – |

Reading the table:

- **Cases**: Codesys and TwinCAT run 60 cases, Siemens 58; the two 16 KB cases run only on Codesys
  and TwinCAT. The memory block is always as large as declared.
- **Timing setup**: Codesys and TwinCAT use a 16 KB block with time block size 128 and compare the
  first and last tenth of the samples; Siemens uses a 4 KB block with time block size 64 and the
  first and last 100 samples. The longest appends are therefore not directly comparable; the
  average is: relative to the CX9240, the PFC200 is about 3× slower, the S7-1511 about 9×, the
  S7-1212C G2 about 33×.
- **Raw peaks** include interruptions by other tasks (on the PFC200 the fieldbus tasks
  that ran alongside); they do not measure the writer.
- **Siemens before the speed rework**: S7-1511 average 101 µs, longest 1049 µs; S7-1212C G2
  average 395 µs, longest 3262 µs.

The average append is short and constant; the longest is the one that closes a block of timestamps
and packs it, so it grows with the time block size, not with the fill level. With time block size 32
the longest append measured 67 µs on the PFC200 (same average), with the default 128 on a 16 KB
block 188–354 µs; on a PFC200, set `TimeBlockSize` to 32 if a single call must stay well below 100
µs (the CX9240 stays at 68 µs with 128), at the cost of about 0.5 bytes more per sample.
Interruptions by other tasks of the same priority add to single calls (up to 3.5 ms measured
alongside fieldbus tasks), which matters for the cycle budget, not for the writer.

On Siemens an FC call costs about 1.5 µs (S7-1500) or 4 µs (S7-1200 G2), so the append path does
its 64-bit work inline and makes about ten calls. The Siemens timing case records regular
timestamps, so its time blocks close without packing bits; with timestamps that jitter, closing a
block of 64 adds an estimated 0.25 ms on the S7-1200 G2. Budget about 0.15 ms per series and
cycle on an S7-1200 G2 and 0.05 ms on an S7-1500, plus the occasional block close.

## Choosing settings

How many samples a block holds depends mostly on the values and on how the program records them.
Measured with the Java reference writer (the same bytes as the PLC), 10 KB block, defaults:

| Data (one sample per second unless noted) | Samples | Covers |
|---|---|---|
| DOUBLE, slowly changing (a step every minute) | 26,184 | 7.3 h |
| DOUBLE, rounded to 0.1 (slow sine) | 7,848 | 2.2 h |
| DOUBLE, scaled analog input (`raw × 100 / 27648`) | 655 | 11 min |
| DOUBLE, random full-precision values | 489 | 8 min |
| BOOLEAN, any values | 19,016 | 5.3 h |
| BOOLEAN, recorded only on change (1 s to 20 min apart) | 2,431 | 16.6 days |

- **The defaults** (`TimeBlockSize` 0 = automatic: 32 below 3 KB usable block size, 64 below
  8 KB, 128 from 8 KB; `TimeAreaShare` 0 = BOOLEAN 75, INT32 50, INT64 40, FLOAT 60, DOUBLE 60 %)
  favour regular sampling of well-behaved values and stay reasonable for noisy ones.
- **Regular, slowly changing values**: the timestamps take most of the room. A larger
  `TimeAreaShare` (FLOAT/DOUBLE up to 80 %) adds more.
- **Noisy values**: set a smaller `TimeAreaShare` (15–30 %). The defaults give such series up to
  half of what a tuned setting gives (the scaled analog input: 655 samples with the defaults,
  1,396 with `TimeBlockSize` 32 and `TimeAreaShare` 15).
- **Scaled analog values**: doubles like `raw × 100 / 27648` have random-looking last bits and
  cost about 7 bytes each. Record the raw integer as INT32 and scale at the receiver, or round to
  the real resolution: several times more samples.
- **Booleans and other slow signals**: record on change, not every cycle. Every-second sampling
  costs the same whatever the value; on change, a block lasts days instead of hours. Record the
  current state once after `TSF_Release` (the start of each message), so the receiver can
  tell "no change" from "not recorded".
- **Small blocks** (below 3 KB): leave `TimeBlockSize` automatic (32); 128 reserves 1 KB for the
  open time block.

## Error numbers

`16#0000` OK. Init: `16#8101` block too small, `16#8102` block too large, `16#8103` bad device
path, `16#8104` bad measurement, `16#8105` bad data type, `16#8106` bad time block size, `16#8107`
bad time-area share, `16#8108` bad maximum message size, `16#810C` writer locked (release or
unlock it first). Append: `16#8201` busy, `16#8202` full,
`16#8203` time order (also counted in `TimeOrderCount`), `16#8204` wrong type. Aligned writer: init `16#8109` bad column count (0 or
more than 16), `16#810A` two columns with the same name, `16#810B` bad `MaxRows` (negative, or
more rows than the block holds); set `16#8206` bad column number; append `16#8205` no value set in
the row. Prepare: `16#8301` nothing recorded, `16#8302` not
recording. Lock, unlock and release: `16#8401` not prepared, `16#8402` not locked (`16#8403` is no
longer used). Copy
(`TSF_CopyMessage`): `16#8501` buffer too small, `16#8502` a block move failed (Siemens only;
the Codesys and TwinCAT copy cannot fail once the buffer is large enough). Any call:
`16#8F01` block changed, `16#8F02` not initialised.

## Running the tests

`codesys/test` holds three test programs; add them to a task (for example priority 15, 50 ms):

1. `TSF_TestPlatform` checks the platform assumptions (byte order, 64-bit arithmetic, float bits,
   clock) on its own; `Passed` must be TRUE before anything else counts.
2. `TSF_TestMain`: set `Start` to TRUE. It runs the step cases (golden messages compared byte for
   byte with the Java reference, lifecycle and refusals), the recording cases (compared by CRC-32
   with the Java reference) and the timing case, a limited amount of work per cycle. `Summary`
   shows passed and failed cases; `Results`, `RecResults` and `Timing` the details.
3. `TSF_AlignedTest` (aligned writer): set `Start` to TRUE. It runs the step cases of
   `TSF_AlignedTestVectors` (lifecycle, whole-row rejections, refusals, 16 columns; one case per
   cycle), then records its recording cases (golden messages compared byte for byte, the others by
   CRC-32 per 256-byte window over the segments, then once more after `TSF_AlignedCopyMessage`),
   `MaxRowsPerCycle` rows and `MaxCrcBytesPerCycle` bytes per cycle. `a_golden_all_types_typed`
   records the rows of `a_golden_all_types` through the typed setters (`TSF_AlignedSetBool` ...
   `TSF_AlignedSetLReal`) instead of `TSF_AlignedSetBits` and must give the same message. Cases with
   more columns than `TSF_MAX_COLUMNS` (if it was lowered) are skipped: they count in
   `Summary.Skipped`, not as passed or failed. `Summary`, `StepResults` and
   `Results` as for `TSF_TestMain`; `Results` of `a_fill_16k` also holds the row times of the
   first and the last tenth of its rows, measured as in `TSF_TestMain`'s timing case: only the
   sets and `TSF_AlignedAppendRow` are timed (the values are computed before), the case runs 5 times
   with the same rows and every row keeps its shortest time (longest and average of these; the raw
   peaks in `PeakAppendUs...`; `TimingMeasured` FALSE if it accepted fewer than 10 rows);
   `WriterSize` the memory of one `TSF_AlignedWriter`.
4. `export_results.py` writes everything to a file, failed cases first.

On TwinCAT, call the programs from `MAIN` (`TSF_TestPlatform(); TSF_TestMain(); TSF_AlignedTest();`,
in the PlcTask, 10 ms or slower), set `TSF_TestMain.Start` and `TSF_AlignedTest.Start` online and
read `TSF_TestMain.Summary` and `TSF_AlignedTest.Summary`. It runs the same cases as Codesys,
including the 16 KB ones; `TSF_TestNowNs` uses the CPU counter (`GETCPUCOUNTER`, 100 ns steps).

On Siemens, call instances of `TSF_TestPlatform` and `TSF_TestMain` from OB1 and set `Start` of
`TSF_TestMain` (Modify in the instance DB). It runs the same cases as Codesys without the
16 KB ones: one step of a step case per cycle, `MaxSamplesPerCycle` samples (default 20) and
`MaxCrcBytesPerCycle` bytes (default 256) of a recording case per cycle. The timing case uses
the 4 KB block (time block size 64) and the `RUNTIME` instruction. Read `Summary`, `Results`,
`RecResults` and `Timing` in the instance DB. The vectors, the 4 KB block and the results need
about 30 KB of work memory besides the code: on an S7-1200, run the tests in a project of their
own rather than next to a production program.

`TSF_AlignedTest` (aligned writer) works the same way: set `Start`; it runs the aligned step
cases (one step per cycle), then the recording cases without the 16 KB one (`MaxRowsPerCycle`
rows and `MaxCrcBytesPerCycle` bytes per cycle) and times the rows of case `TimingCase`
(default 4, `a_regular_4d`) with `RUNTIME`, as on Codesys: only the sets and
`TSF_AlignedAppendRow`, the case 5 times with the same rows, every row of the first and the last
tenth its shortest time (raw peaks in `PeakAppendUs...`). Read `Summary`, `StepResults`, `Results`
and `Timing`.
Its vectors, blocks and the writer with 16 columns need work memory of their own: on an S7-1200
load it in a project without `TSF_TestMain` if both do not fit. To use fewer columns, lower the
16 (and the segment count 34 = 2 x 16 + 2) in `TSF_Types.udt` (`TSF_AlignedDefinition`,
`TSF_AlignedWriter`), in `TSF_Aligned.scl` (`TSF_AlignedInit`, `TSF_AClearWriter`,
`TSF_AResetData`) and in `TSF_AlignedTest.scl` (`TSF_AClearDefinition`), and set the constant
`MAX_COLUMNS` in `TSF_AlignedTest.scl` to the same number: the test skips the cases with more
columns by that constant, so a value left at 16 lets them through to arrays that are too small
(with four columns, a five-column case). The skipped cases, `al_sixteen_columns` among them,
count in `Summary.Skipped`, not as passed or failed.

TIA compiles the tests with warnings "The parameter ... may not be initialized" (`Finished` in
`TSF_TestPlatform`, `Summary`, `Results`, `RecResults` and `Timing` in `TSF_TestMain`). They are
expected: an FB keeps its outputs in the instance DB from cycle to cycle, and both test FBs build
their results there over many cycles. The writer itself compiles without warnings.

## Diagnosing a failed test case

`FirstBadStep` and `BadField` (step cases) or `FirstBadWindow` and `FirstBadByte` (recording cases)
locate the first difference; `DumpCase` / `DumpRecording` write the message to a file for a byte
comparison with the reference writer's `target/st-vectors/`.

On TwinCAT the file goes to the TwinCAT boot directory of the controller (on Windows
`C:\TwinCAT\3.1\Boot\` up to build 4024, `C:\ProgramData\Beckhoff\TwinCAT\3.1\Boot\` from 4026;
on TwinCAT/BSD `/usr/local/etc/TwinCAT/3.1/Boot/`); to write elsewhere, set
`TSF_TestMain.Dump.Directory` online to an absolute directory ending in a separator.
`Dump.ErrorId` holds the error number of a failed file function (Beckhoff ADS return codes, for
example 1804 = path not found), or `16#FFFFFFFF` when a write wrote fewer bytes than asked
without reporting an error (for example on a full disk); in both cases the dump stops and closes
the file, and `DumpDone` stays FALSE.

On Siemens there is no dump to a file: `FirstBadByte` and `FirstBadWindow` locate the difference,
and the message bytes can be read online in the instance DB of `TSF_TestMain` (`Block4k`,
`BlockSmall`) and compared with the file of the same name in the reference
writer's `target/st-vectors/`.
