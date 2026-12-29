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
(* Platform gate for Codesys: checks the platform assumptions the writer relies on. Add it to a cyclic task; it runs once.
   Watch: Finished, Passed, FailedCheck (number of the first failing check, 0 = none),
   NowMs (compare with the time shown by the IDE, UTC). *)
PROGRAM TSF_TestPlatform
VAR
    Finished : BOOL;
    Passed : BOOL;
    FailedCheck : INT;
    NowMs : LINT;

    Buf : ARRAY[0..31] OF BYTE;
    Buf1 : ARRAY[1..16] OF BYTE;
    U1 : TSF_RealBits;
    U2 : TSF_RealBits;
    L1 : TSF_LRealBits;
    L2 : TSF_LRealBits;
    I : INT;
    Off : DINT;
    Pos : DINT;
    V : LWORD;
    T : LINT;
END_VAR
IF Finished THEN
    RETURN;
END_IF
FailedCheck := 0;

(* 1: REAL bit view *)
U1.Value := 1.5;
IF U1.Bits <> 16#3FC00000 AND FailedCheck = 0 THEN FailedCheck := 1; END_IF

(* 2: LREAL bit view *)
L1.Value := 1.5;
IF L1.Bits <> 16#3FF8000000000000 AND FailedCheck = 0 THEN FailedCheck := 2; END_IF

(* 3: NaN bits survive a copy as REAL (standard NaN and a NaN with payload 1) *)
U1.Bits := 16#7FC00000;
U2.Value := U1.Value;
IF U2.Bits <> 16#7FC00000 AND FailedCheck = 0 THEN FailedCheck := 3; END_IF
U1.Bits := 16#7FC00001;
U2.Value := U1.Value;
IF U2.Bits <> 16#7FC00001 AND FailedCheck = 0 THEN FailedCheck := 3; END_IF

(* 4: NaN bits survive a copy as LREAL; -0.0 keeps its sign *)
L1.Bits := 16#7FF8000000000001;
L2.Value := L1.Value;
IF L2.Bits <> 16#7FF8000000000001 AND FailedCheck = 0 THEN FailedCheck := 4; END_IF
L1.Bits := 16#8000000000000000;
L2.Value := L1.Value;
IF L2.Bits <> 16#8000000000000000 AND FailedCheck = 0 THEN FailedCheck := 4; END_IF

(* 5: big-endian DWORD and LWORD *)
FOR I := 0 TO 31 DO Buf[I] := 0; END_FOR
Off := TSF_PutDWord(Buf, 0, 16#01020304);
Off := TSF_PutLWord(Buf, Off, 16#1122334455667788);
IF (Off <> 12 OR Buf[0] <> 16#01 OR Buf[3] <> 16#04 OR Buf[4] <> 16#11 OR Buf[11] <> 16#88
    OR TSF_GetDWord(Buf, 0) <> 16#01020304 OR TSF_GetLWord(Buf, 4) <> 16#1122334455667788)
    AND FailedCheck = 0 THEN
    FailedCheck := 5;
END_IF

(* 6: varints: uvarint3(100) = E4 80 00, uvarint(300) = AC 02 *)
Off := TSF_PutUvarint3(Buf, 12, 100);
Off := TSF_PutUvarint(Buf, Off, 300);
IF (Off <> 17 OR Buf[12] <> 16#E4 OR Buf[13] <> 16#80 OR Buf[14] <> 16#00
    OR Buf[15] <> 16#AC OR Buf[16] <> 16#02 OR TSF_UvarintSize(300) <> 2) AND FailedCheck = 0 THEN
    FailedCheck := 6;
END_IF

(* 7: bit packing, most significant bit first *)
FOR I := 0 TO 31 DO Buf[I] := 0; END_FOR
Pos := TSF_PutBits(Buf, 3, 2#101, 3);
IF (Pos <> 6 OR Buf[0] <> 16#14 OR TSF_GetBits(Buf, 3, 3) <> 2#101) AND FailedCheck = 0 THEN
    FailedCheck := 7;
END_IF
V := 16#8123456789ABCDEF;
Pos := TSF_PutBits(Buf, 13, V, 64);
IF (Pos <> 77 OR TSF_GetBits(Buf, 13, 64) <> V OR Buf[0] <> 16#14) AND FailedCheck = 0 THEN
    FailedCheck := 7;
END_IF

(* 8: blocks with a lower bound other than 0 *)
FOR I := 1 TO 16 DO Buf1[I] := 0; END_FOR
Off := TSF_PutDWord(Buf1, 0, 16#A1B2C3D4);
IF (Buf1[1] <> 16#A1 OR Buf1[4] <> 16#D4) AND FailedCheck = 0 THEN FailedCheck := 8; END_IF

(* 9: LWORD to LINT keeps the bits (used for timestamps in the test vectors) *)
T := LWORD_TO_LINT(16#8000000000000000);
IF (T >= 0 OR LINT_TO_LWORD(T) <> 16#8000000000000000 OR LWORD_TO_LINT(16#FFFFFFFFFFFFFFFF) <> -1)
    AND FailedCheck = 0 THEN
    FailedCheck := 9;
END_IF

(* 10: clock between 2025-01-01 and 2100-01-01 (UTC, ms) *)
NowMs := TSF_NowMs();
IF (NowMs < 1735689600000 OR NowMs > 4102444800000) AND FailedCheck = 0 THEN
    FailedCheck := 10;
END_IF

Passed := FailedCheck = 0;
Finished := TRUE;
END_PROGRAM
