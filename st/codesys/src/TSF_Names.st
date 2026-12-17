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
(* TsFile PLC writer: series names (port of the Java SeriesDefinition checks and
   splitDevicePath). Path levels and the measurement may only contain
   ASCII letters, digits and '_'. The device id has 2 segments for 3 levels (root.a + b) and
   one segment per level after the third for longer paths (root.a.b + c + ...). Every
   segment and the measurement are 1-63 bytes. Every level after root and the measurement must
   also be read as an identifier by the standard path parser (PathLexer/PathParser of Apache
   TsFile): not digits only, not digits-e-digits (an exponent number), and not one of the
   keywords root, time, timestamp in any letter case. *)

(* TRUE if the character is A-Z, a-z, 0-9 or '_'. *)
FUNCTION TSF_NameChar : BOOL
VAR_INPUT
    C : BYTE;
END_VAR
TSF_NameChar := (C >= 16#41 AND C <= 16#5A) OR (C >= 16#61 AND C <= 16#7A)
    OR (C >= 16#30 AND C <= 16#39) OR C = 16#5F;
END_FUNCTION

(* TRUE if the Length characters from Start of Text (already checked with TSF_NameChar) are read
   as an identifier by the standard path parser: not [0-9]+, not [0-9]+[eE][0-9]+, and not root,
   time or timestamp in any letter case. *)
FUNCTION TSF_IsIdentifier : BOOL
VAR_INPUT
    Text : STRING(254);
    Start : INT;
    Length : INT;
END_VAR
VAR
    I : INT;
    C : BYTE;
    Exponent : INT;
    Other : BOOL;
    Lower : ARRAY[0..8] OF BYTE;
END_VAR
(* digits, at most one e/E between digits, nothing else *)
Exponent := -1;
Other := FALSE;
FOR I := 0 TO Length - 1 DO
    C := Text[Start + I];
    IF C < 16#30 OR C > 16#39 THEN
        IF (C = 16#45 OR C = 16#65) AND Exponent < 0 THEN
            Exponent := I;
        ELSE
            Other := TRUE;
        END_IF
    END_IF
END_FOR
IF NOT Other THEN
    IF Exponent < 0 THEN
        TSF_IsIdentifier := FALSE;              (* digits only *)
        RETURN;
    END_IF
    IF Exponent > 0 AND Exponent < Length - 1 THEN
        TSF_IsIdentifier := FALSE;              (* exponent number *)
        RETURN;
    END_IF
END_IF
(* keywords: compare in lower case (letters only; OR 16#20 maps A-Z to a-z) *)
IF Length = 4 OR Length = 9 THEN
    FOR I := 0 TO Length - 1 DO
        Lower[I] := Text[Start + I] OR 16#20;
    END_FOR
    IF Length = 4 AND Lower[0] = 16#72 AND Lower[1] = 16#6F AND Lower[2] = 16#6F
        AND Lower[3] = 16#74 THEN
        TSF_IsIdentifier := FALSE;              (* root *)
        RETURN;
    END_IF
    IF Lower[0] = 16#74 AND Lower[1] = 16#69 AND Lower[2] = 16#6D AND Lower[3] = 16#65 THEN
        IF Length = 4 THEN
            TSF_IsIdentifier := FALSE;          (* time *)
            RETURN;
        END_IF
        IF Lower[4] = 16#73 AND Lower[5] = 16#74 AND Lower[6] = 16#61 AND Lower[7] = 16#6D
            AND Lower[8] = 16#70 THEN
            TSF_IsIdentifier := FALSE;          (* timestamp *)
            RETURN;
        END_IF
    END_IF
END_IF
TSF_IsIdentifier := TRUE;
END_FUNCTION

(* Checks the measurement: TSF_OK or TSF_E_BAD_MEASUREMENT. *)
FUNCTION TSF_CheckMeasurement : WORD
VAR_INPUT
    Name : STRING(63);
END_VAR
VAR
    Length : INT;
    I : INT;
END_VAR
Length := LEN(Name);
IF Length < 1 OR Length > 63 THEN
    TSF_CheckMeasurement := TSF_E_BAD_MEASUREMENT;
    RETURN;
END_IF
FOR I := 0 TO Length - 1 DO
    IF NOT TSF_NameChar(Name[I]) THEN
        TSF_CheckMeasurement := TSF_E_BAD_MEASUREMENT;
        RETURN;
    END_IF
END_FOR
IF NOT TSF_IsIdentifier(Name, 0, Length) THEN
    TSF_CheckMeasurement := TSF_E_BAD_MEASUREMENT;
    RETURN;
END_IF
TSF_CheckMeasurement := TSF_OK;
END_FUNCTION

(* Number of levels of a device path (dots + 1). *)
FUNCTION TSF_PathLevels : INT
VAR_INPUT
    Path : STRING(254);
END_VAR
VAR
    I : INT;
    Num : INT;
END_VAR
Num := 1;
FOR I := 0 TO LEN(Path) - 1 DO
    IF Path[I] = 16#2E THEN
        Num := Num + 1;
    END_IF
END_FOR
TSF_PathLevels := Num;
END_FUNCTION

(* Checks the device path: TSF_OK or TSF_E_BAD_DEVICE_PATH. *)
FUNCTION TSF_CheckDevicePath : WORD
VAR_INPUT
    Path : STRING(254);
END_VAR
VAR
    Length : INT;
    Levels : INT;
    FirstSegmentLevels : INT;
    I : INT;
    Level : INT;
    LevelStart : INT;
    SegmentStart : INT;
    Dot : BOOL;
END_VAR
Length := LEN(Path);
Levels := TSF_PathLevels(Path);
(* at least 3 levels, the first one is exactly 'root' *)
IF Levels < 3 OR Length < 5 OR Path[0] <> 16#72 OR Path[1] <> 16#6F OR Path[2] <> 16#6F
    OR Path[3] <> 16#74 OR Path[4] <> 16#2E THEN
    TSF_CheckDevicePath := TSF_E_BAD_DEVICE_PATH;
    RETURN;
END_IF
IF Levels = 3 THEN
    FirstSegmentLevels := 2;
ELSE
    FirstSegmentLevels := 3;
END_IF
Level := 0;
LevelStart := 0;
SegmentStart := 0;
FOR I := 0 TO Length DO
    IF I = Length THEN
        Dot := TRUE;
    ELSE
        Dot := Path[I] = 16#2E;
    END_IF
    IF Dot THEN
        (* the level [LevelStart, I) must not be empty *)
        IF I = LevelStart THEN
            TSF_CheckDevicePath := TSF_E_BAD_DEVICE_PATH;
            RETURN;
        END_IF
        (* every level after root must be read as an identifier *)
        IF Level > 0 AND NOT TSF_IsIdentifier(Path, LevelStart, I - LevelStart) THEN
            TSF_CheckDevicePath := TSF_E_BAD_DEVICE_PATH;
            RETURN;
        END_IF
        Level := Level + 1;
        IF Level >= FirstSegmentLevels THEN
            (* end of a segment [SegmentStart, I) *)
            IF I - SegmentStart > 63 THEN
                TSF_CheckDevicePath := TSF_E_BAD_DEVICE_PATH;
                RETURN;
            END_IF
            SegmentStart := I + 1;
        END_IF
        LevelStart := I + 1;
    ELSIF NOT TSF_NameChar(Path[I]) THEN
        TSF_CheckDevicePath := TSF_E_BAD_DEVICE_PATH;
        RETURN;
    END_IF
END_FOR
TSF_CheckDevicePath := TSF_OK;
END_FUNCTION

(* Writes the serialised device id (segment count, then each segment as zstr) of a checked
   path; returns the offset after it. Its size is always LEN(Path) + 2. *)
FUNCTION TSF_PutDeviceId : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Off : DINT;
    Path : STRING(254);
END_VAR
VAR
    Length : INT;
    Levels : INT;
    FirstSegmentLevels : INT;
    I : INT;
    Level : INT;
    SegmentStart : INT;
    Dot : BOOL;
    O : DINT;
END_VAR
Length := LEN(Path);
Levels := TSF_PathLevels(Path);
IF Levels = 3 THEN
    FirstSegmentLevels := 2;
    O := TSF_PutUvarint(Block, Off, 2);
ELSE
    FirstSegmentLevels := 3;
    O := TSF_PutUvarint(Block, Off, INT_TO_UDINT(Levels - 2));
END_IF
Level := 0;
SegmentStart := 0;
FOR I := 0 TO Length DO
    IF I = Length THEN
        Dot := TRUE;
    ELSE
        Dot := Path[I] = 16#2E;
    END_IF
    IF Dot THEN
        Level := Level + 1;
        IF Level >= FirstSegmentLevels THEN
            O := TSF_PutZstr(Block, O, Path, SegmentStart, I - SegmentStart);
            SegmentStart := I + 1;
        END_IF
    END_IF
END_FOR
TSF_PutDeviceId := O;
END_FUNCTION
