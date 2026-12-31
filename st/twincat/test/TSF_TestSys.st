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
(* Platform-specific parts of the test programs, TwinCAT 3: they replace the
   objects of the same name in st/codesys/test/TSF_TestSys.st and keep their interfaces. Needs the
   library Tc2_System. *)

(* Monotonic time in nanoseconds: the CPU counter in 100 ns steps. *)
FUNCTION TSF_TestNowNs : LWORD
VAR
    Counter : GETCPUCOUNTER;
END_VAR
Counter();
TSF_TestNowNs := (SHL(UDINT_TO_LWORD(Counter.cpuCntHiDW), 32) OR UDINT_TO_LWORD(Counter.cpuCntLoDW)) * 100;
END_FUNCTION

(* Writes a message given as three segments to a file, over several calls.
   Call with Start = TRUE once (while not Busy), then every cycle with Start = FALSE until Busy is
   FALSE; Done or Error tell the outcome until a call with Reset = TRUE. The file goes to the
   TwinCAT boot directory of the controller (PATH_BOOTPATH: on Windows C:\TwinCAT\3.1\Boot\ up to
   build 4024, C:\ProgramData\Beckhoff\TwinCAT\3.1\Boot\ from 4026; on TwinCAT/BSD
   /usr/local/etc/TwinCAT/3.1/Boot/), or to Directory if that is set (with a closing separator). *)
FUNCTION_BLOCK TSF_TestDump
VAR_INPUT
    Start : BOOL;
    Reset : BOOL;
    FileName : STRING(80);
    Buffer : ARRAY[1..3] OF POINTER TO BYTE;
    Length : ARRAY[1..3] OF DINT;
END_VAR
VAR_OUTPUT
    Busy : BOOL;
    Done : BOOL;
    Error : BOOL;
    (* error number of the failed file function, 0 = none; SHORT_WRITE when a write wrote fewer
       bytes than asked without reporting an error *)
    ErrorId : UDINT;
END_VAR
VAR CONSTANT
    SHORT_WRITE : UDINT := 16#FFFFFFFF;
END_VAR
VAR
    (* empty: the boot directory; otherwise an absolute directory ending in a separator *)
    Directory : STRING(80) := '';
    (* 0 idle, 1 open, 2 wait for open, 3 write segment Seg, 4 wait for write, 5 close,
       6 wait for close, 7 finish *)
    Step : INT;
    Seg : INT;
    FOpen : FB_FileOpen;
    FWrite : FB_FileWrite;
    FClose : FB_FileClose;
    Handle : UINT;
END_VAR

IF Reset THEN
    Done := FALSE;
    Error := FALSE;
    ErrorId := 0;
END_IF
IF Start AND NOT Busy THEN
    Busy := TRUE;
    Done := FALSE;
    Error := FALSE;
    ErrorId := 0;
    Step := 1;
END_IF
CASE Step OF
    1:
        FOpen(bExecute := FALSE);
        IF Directory = '' THEN
            FOpen(sNetId := '', sPathName := FileName,
                nMode := FOPEN_MODEWRITE OR FOPEN_MODEBINARY, ePath := PATH_BOOTPATH, bExecute := TRUE);
        ELSE
            FOpen(sNetId := '', sPathName := CONCAT(Directory, FileName),
                nMode := FOPEN_MODEWRITE OR FOPEN_MODEBINARY, ePath := PATH_GENERIC, bExecute := TRUE);
        END_IF
        Step := 2;
    2:
        FOpen(bExecute := FALSE);
        IF NOT FOpen.bBusy THEN
            IF FOpen.bError THEN
                Error := TRUE;
                ErrorId := FOpen.nErrId;
                Step := 7;
            ELSE
                Handle := FOpen.hFile;
                Seg := 1;
                Step := 3;
            END_IF
        END_IF
    3:
        IF Length[Seg] > 0 THEN
            FWrite(bExecute := FALSE);
            FWrite(sNetId := '', hFile := Handle, pWriteBuff := Buffer[Seg],
                cbWriteLen := DINT_TO_UDINT(Length[Seg]), bExecute := TRUE);
            Step := 4;
        ELSIF Seg < 3 THEN
            Seg := Seg + 1;
        ELSE
            Step := 5;
        END_IF
    4:
        FWrite(bExecute := FALSE);
        IF NOT FWrite.bBusy THEN
            IF FWrite.bError THEN
                Error := TRUE;
                ErrorId := FWrite.nErrId;
                Step := 5;
            ELSIF FWrite.cbWrite <> DINT_TO_UDINT(Length[Seg]) THEN
                (* a short write (for example a full disk) does not set bError *)
                Error := TRUE;
                ErrorId := SHORT_WRITE;
                Step := 5;
            ELSIF Seg < 3 THEN
                Seg := Seg + 1;
                Step := 3;
            ELSE
                Step := 5;
            END_IF
        END_IF
    5:
        FClose(bExecute := FALSE);
        FClose(sNetId := '', hFile := Handle, bExecute := TRUE);
        Step := 6;
    6:
        FClose(bExecute := FALSE);
        IF NOT FClose.bBusy THEN
            IF FClose.bError AND NOT Error THEN
                Error := TRUE;
                ErrorId := FClose.nErrId;
            END_IF
            Step := 7;
        END_IF
    7:
        Done := NOT Error;
        Busy := FALSE;
        Step := 0;
END_CASE
END_FUNCTION_BLOCK
