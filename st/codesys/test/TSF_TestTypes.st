(*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *)
(* Test vector types; values in TSF_TestVectors. *)

(* A recording case: samples computed by TSF_TestPatterns, expected results from the
   reference writer. *)
TYPE TSF_VecRecording :
STRUCT
    Name : STRING(63);
    (* 1 single, 2 regular, 3 irregular, 4 constant, 5 noisy, 6 fill *)
    Pattern : USINT;
    DataType : USINT;
    BlockSize : DINT;
    Seed : DWORD;
    (* number of samples, 0 = until full *)
    Count : DINT;
    MsgLength : DINT;
    SampleCount : UDINT;
    RejectedCount : UDINT;
    Crc : DWORD;
    (* window CRCs: TSF_TestVectors.Windows[WindowFirst .. WindowFirst + WindowCount - 1] *)
    WindowFirst : INT;
    WindowCount : INT;
END_STRUCT
END_TYPE

(* A step case: definition, block size and the steps
   TSF_TestVectors.Steps[StepFirst .. StepFirst + StepCount - 1]. *)
TYPE TSF_VecStepCase :
STRUCT
    Name : STRING(63);
    DevicePath : STRING(254);
    Measurement : STRING(63);
    DataType : USINT;
    TimeBlockSize : USINT;
    TimeAreaShare : USINT;
    MaxMessageSize : DINT;
    BlockSize : DINT;
    StepFirst : INT;
    StepCount : INT;
    (* golden cases: expected message TSF_TestVectors.Golden[GoldenFirst ..], else 0 *)
    GoldenFirst : INT;
    GoldenLength : INT;
END_STRUCT
END_TYPE

(* One step with its expected result and status. *)
TYPE TSF_VecStep :
STRUCT
    (* 1 INIT, 2 APPEND, 3 PREPARE, 4 LOCK, 5 UNLOCK, 6 RELEASE *)
    Op : USINT;
    (* APPEND: append function by data type code *)
    VType : USINT;
    (* APPEND: timestamp and raw value bits *)
    Stamp : LWORD;
    Bits : LWORD;
    (* APPEND/PREPARE: 1 = pass a block of another length *)
    Arg : DWORD;
    Result : WORD;
    State : USINT;
    Busy : BOOL;
    Done : BOOL;
    Error : BOOL;
    ErrorID : WORD;
    Full : BOOL;
    RejectedCount : UDINT;
    TimeOrderCount : UDINT;
    SampleCount : UDINT;
    MsgLength : DINT;
    Crc : DWORD;
END_STRUCT
END_TYPE

(* An aligned case (TSF_AlignedTestVectors): rows given explicitly (Pattern 0: Rows/Cells) or
   computed by TSF_AlignedTest (2 regular, 3 irregular, 5 noisy; StAlignedPatterns.java), expected
   results from the reference writer. *)
TYPE TSF_VecAlignedCase :
STRUCT
    Name : STRING(63);
    DevicePath : STRING(254);
    Pattern : USINT;
    (* milliseconds between rows (irregular: plus 0 .. Period / 2 - 1) *)
    Period : DINT;
    (* number of rows, 0 = until full *)
    Count : DINT;
    BlockSize : DINT;
    Seed : DWORD;
    (* stage the values through the typed setters (TSF_AlignedSetBool, ...) instead of
       TSF_AlignedSetBits; such a case shares its columns, rows and message with another one *)
    Typed : BOOL;
    (* columns TSF_AlignedTestVectors.Columns[ColumnFirst .. ColumnFirst + ColumnCount - 1] *)
    ColumnFirst : INT;
    ColumnCount : INT;
    (* Pattern 0: timestamps Rows[RowFirst ..], values Cells[CellFirst ..] row by row, else 0 *)
    RowFirst : INT;
    CellFirst : INT;
    MsgLength : DINT;
    RowCount : UDINT;
    RejectedCount : UDINT;
    SegCount : USINT;
    Crc : DWORD;
    WindowFirst : INT;
    WindowCount : INT;
    (* golden cases: expected message Golden[GoldenFirst ..], else 0 *)
    GoldenFirst : INT;
    GoldenLength : INT;
END_STRUCT
END_TYPE

TYPE TSF_VecAlignedColumn :
STRUCT
    Name : STRING(15);
    DataType : USINT;
    (* step cases: weight of the value area, 0 = default *)
    Weight : USINT;
    (* 0 present in every row, 1 missing when the row's random number MOD 4 = 0, 2 never *)
    Presence : USINT;
END_STRUCT
END_TYPE

(* One generated row of an aligned recording case (TSF_ATestGen), recorded by TSF_ATestPut. *)
TYPE TSF_ATestRowData :
STRUCT
    Stamp : LINT;
    ColumnCount : INT;
    Present : ARRAY[1..TSF_MAX_COLUMNS] OF BOOL;
    DataType : ARRAY[1..TSF_MAX_COLUMNS] OF USINT;
    Bits : ARRAY[1..TSF_MAX_COLUMNS] OF LWORD;
END_STRUCT
END_TYPE

(* An aligned step case: definition (columns TSF_AlignedTestVectors.Columns[ColumnFirst ..]; a
   ColumnCount above TSF_MAX_COLUMNS is passed as is with the first TSF_MAX_COLUMNS columns), block
   size and the steps Steps[StepFirst .. StepFirst + StepCount - 1]. *)
TYPE TSF_VecAlignedStepCase :
STRUCT
    Name : STRING(63);
    DevicePath : STRING(254);
    ColumnFirst : INT;
    ColumnCount : INT;
    TimeWeight : USINT;
    TimeBlockSize : USINT;
    MaxRows : DINT;
    MaxMessageSize : DINT;
    BlockSize : DINT;
    StepFirst : INT;
    StepCount : INT;
END_STRUCT
END_TYPE

(* One step of an aligned step case with its expected result and status. *)
TYPE TSF_VecAlignedStep :
STRUCT
    (* 1 INIT, 2 APPEND_ROW, 3 PREPARE, 4 LOCK, 5 UNLOCK, 6 RELEASE, 7 SET *)
    Op : USINT;
    (* SET: column, value type and raw bits (TSF_AlignedSetBits); APPEND_ROW: timestamp *)
    Column : USINT;
    VType : USINT;
    Stamp : LWORD;
    Bits : LWORD;
    (* SET/APPEND_ROW/PREPARE: 1 = pass a block of another length *)
    Arg : DWORD;
    Result : WORD;
    State : USINT;
    Busy : BOOL;
    Done : BOOL;
    Error : BOOL;
    ErrorID : WORD;
    Full : BOOL;
    RejectedCount : UDINT;
    TimeOrderCount : UDINT;
    RowCount : UDINT;
    MsgLength : DINT;
    SegCount : USINT;
    Crc : DWORD;
END_STRUCT
END_TYPE

(* One value of an explicit row. *)
TYPE TSF_VecCell :
STRUCT
    Present : BOOL;
    Bits : LWORD;
END_STRUCT
END_TYPE

(* Result of one test case. *)
TYPE TSF_TestCase :
STRUCT
    Name : STRING(63);
    Ran : BOOL;
    Passed : BOOL;
    (* aligned cases: not run because the case has more columns than TSF_MAX_COLUMNS *)
    Skipped : BOOL;
    (* first step whose result or status differs, -1 = none; recording cases use 0 for any
       difference outside the window CRCs *)
    FirstBadStep : INT;
    (* which value differed: 1 Result (recording cases: of TSF_Init or TSF_Prepare), 2 State,
       3 Busy, 4 Done, 5 Error, 6 ErrorID, 7 Full, 8 RejectedCount, 9 SampleCount,
       10 MsgLength, 11 Crc, 12 block size not supported, 13 block never full (Got = samples),
       14-17 TSF_CopyMessage on a golden message: 14 result, 15 Length, 16 copied byte, 17 refusal;
       aligned cases: 9 = RowCount, 18 SegCount, 19 CRC of the copied message; 20 TimeOrderCount
       (step cases) *)
    BadField : USINT;
    Expected : LWORD;
    Got : LWORD;
    (* recording cases: first 256-byte window whose CRC differs, -1 = none *)
    FirstBadWindow : DINT;
    (* golden cases: first message byte that differs from the golden file, -1 = none *)
    FirstBadByte : DINT;
    MsgLength : DINT;
    SampleCount : UDINT;
    RejectedCount : UDINT;
    (* timing case, in microseconds (from a nanosecond timer), for the first tenth of the samples
       (empty block) and the last tenth (nearly full block). Every sample is timed in several runs
       and its shortest time is kept, which removes interruptions by other tasks:
       Max = longest append, Avg = average append, both after that filtering;
       Peak = longest single measurement including interruptions (for the cycle budget). *)
    (* timing case only: FALSE when it accepted fewer than 10 rows (no tenth to time) *)
    TimingMeasured : BOOL;
    MaxAppendUsEmpty : LREAL;
    MaxAppendUsFull : LREAL;
    AvgAppendUsEmpty : LREAL;
    AvgAppendUsFull : LREAL;
    PeakAppendUsEmpty : LREAL;
    PeakAppendUsFull : LREAL;
END_STRUCT
END_TYPE

TYPE TSF_TestSummary :
STRUCT
    Finished : BOOL;
    Passed : INT;
    Failed : INT;
    (* aligned test: cases with more columns than TSF_MAX_COLUMNS (neither passed nor failed) *)
    Skipped : INT;
END_STRUCT
END_TYPE
