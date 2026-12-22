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
(* Platform-specific parts of the test programs: the timer and the file dump. TwinCAT replaces
   these objects by name (st/twincat/test/TSF_TestSys.st). *)

(* Monotonic time in nanoseconds (library SysTimeCore). *)
FUNCTION TSF_TestNowNs : LWORD
VAR
    Ns : SYSTIME;
END_VAR
SysTimeGetNs(Ns);
TSF_TestNowNs := ULINT_TO_LWORD(Ns);
END_FUNCTION

(* Writes a message given as three segments to a file (library CAA File), over several calls.
   Call with Start = TRUE once (while not Busy), then every cycle with Start = FALSE until Busy is
   FALSE; Done or Error tell the outcome until a call with Reset = TRUE. *)
{attribute 'no_assign'}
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
END_VAR
VAR
    (* 0 idle, 1 open, 2 write segment Seg, 3 close, 4 finish *)
    Step : INT;
    Seg : INT;
    FOpen : FILE.Open;
    FWrite : FILE.Write;
    FClose : FILE.Close;
    (* CAA.HANDLE is an alias of __XWORD (library CAA Types, not referenced directly) *)
    Handle : __XWORD;
END_VAR

IF Reset THEN
    Done := FALSE;
    Error := FALSE;
END_IF
IF Start AND NOT Busy THEN
    Busy := TRUE;
    Done := FALSE;
    Error := FALSE;
    Step := 1;
END_IF
CASE Step OF
    1:
        FOpen(xExecute := TRUE, sFileName := FileName, eFileMode := FILE.MODE.MWRITE, xExclusive := TRUE);
        IF FOpen.xDone THEN
            Handle := FOpen.hFile;
            FOpen(xExecute := FALSE);
            Seg := 1;
            Step := 2;
        ELSIF FOpen.xError THEN
            FOpen(xExecute := FALSE);
            Error := TRUE;
            Step := 4;
        END_IF
    2:
        FWrite(xExecute := TRUE, hFile := Handle, pBuffer := Buffer[Seg],
            szSize := DINT_TO_UDINT(Length[Seg]), udiTimeOut := 0);
        IF FWrite.xDone OR FWrite.xError THEN
            Error := Error OR FWrite.xError;
            FWrite(xExecute := FALSE);
            IF Seg < 3 THEN
                Seg := Seg + 1;
            ELSE
                Step := 3;
            END_IF
        END_IF
    3:
        FClose(xExecute := TRUE, hFile := Handle);
        IF FClose.xDone OR FClose.xError THEN
            Error := Error OR FClose.xError;
            FClose(xExecute := FALSE);
            Step := 4;
        END_IF
    4:
        Done := NOT Error;
        Busy := FALSE;
        Step := 0;
END_CASE
END_FUNCTION_BLOCK
