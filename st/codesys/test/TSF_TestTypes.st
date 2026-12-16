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
    (* 1 INIT, 2 APPEND, 3 PREPARE, 4 SEND_STARTED, 5 SEND_FAILED, 6 SEND_CONFIRMED *)
    Op : USINT;
    (* APPEND: append function by data type code *)
    VType : USINT;
    (* APPEND: timestamp and raw value bits *)
    Stamp : LWORD;
    Bits : LWORD;
    (* SEND_FAILED: transport error; APPEND/PREPARE: 1 = pass a block of another length *)
    Arg : DWORD;
    Result : WORD;
    State : USINT;
    Busy : BOOL;
    Done : BOOL;
    Error : BOOL;
    ErrorID : WORD;
    Full : BOOL;
    RejectedCount : UDINT;
    SampleCount : UDINT;
    MsgLength : DINT;
    Crc : DWORD;
END_STRUCT
END_TYPE

(* Result of one test case. *)
TYPE TSF_TestCase :
STRUCT
    Name : STRING(63);
    Ran : BOOL;
    Passed : BOOL;
    (* first step whose result or status differs, -1 = none; recording cases use 0 for any
       difference outside the window CRCs *)
    FirstBadStep : INT;
    (* which value differed: 1 Result (recording cases: of TSF_Init or TSF_Prepare), 2 State,
       3 Busy, 4 Done, 5 Error, 6 ErrorID, 7 Full, 8 RejectedCount, 9 SampleCount,
       10 MsgLength, 11 Crc, 12 block size not supported, 13 block never full (Got = samples),
       14-17 TSF_CopyMessage on a golden message: 14 result, 15 Length, 16 copied byte, 17 refusal *)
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
END_STRUCT
END_TYPE
