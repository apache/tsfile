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
(* TsFile PLC writer: TS_2DIFF stream (port of the Java Ts2Diff). Used for the time stream (64-bit) and for INT32 (32-bit variant) and INT64
   values. Each block = header (packNum, packWidth, minDeltaBase, firstValue) + bit-packed
   deltas. While a block is open its deltas are kept raw (4/8 bytes each) right after the
   reserved header; closing the block packs them in place (at most 128 deltas). *)

FUNCTION TSF_T2HeaderLen : DINT
VAR_INPUT
    IsInt32 : BOOL;
END_VAR
IF IsInt32 THEN
    TSF_T2HeaderLen := 16;
ELSE
    TSF_T2HeaderLen := 24;
END_IF
END_FUNCTION

FUNCTION TSF_T2RawLen : DINT
VAR_INPUT
    IsInt32 : BOOL;
END_VAR
IF IsInt32 THEN
    TSF_T2RawLen := 4;
ELSE
    TSF_T2RawLen := 8;
END_IF
END_FUNCTION

(* Sets up an empty stream in [Start, Limit). *)
FUNCTION TSF_T2Init : BOOL
VAR_IN_OUT
    Stream : TSF_Ts2DiffState;
END_VAR
VAR_INPUT
    Start : DINT;
    LimitPos : DINT;
    BlockSize : USINT;
    IsInt32 : BOOL;
END_VAR
Stream.Start := Start;
Stream.LimitPos := LimitPos;
Stream.BlockSize := BlockSize;
Stream.IsInt32 := IsInt32;
Stream.Write := Start;
Stream.Open := FALSE;
Stream.Pending := 0;
TSF_T2Init := TRUE;
END_FUNCTION

FUNCTION TSF_T2Reset : BOOL
VAR_IN_OUT
    Stream : TSF_Ts2DiffState;
END_VAR
Stream.Write := Stream.Start;
Stream.Open := FALSE;
Stream.Pending := 0;
TSF_T2Reset := TRUE;
END_FUNCTION

(* TRUE if one more value fits, including the header of the open block. *)
FUNCTION TSF_T2Fits : BOOL
VAR_IN_OUT
    Stream : TSF_Ts2DiffState;
END_VAR
VAR
    RequiredEnd : DINT;
END_VAR
IF NOT Stream.Open THEN
    RequiredEnd := Stream.Write + TSF_T2HeaderLen(Stream.IsInt32);
ELSE
    RequiredEnd := Stream.Write + TSF_T2HeaderLen(Stream.IsInt32) + (Stream.Pending + 1) * TSF_T2RawLen(Stream.IsInt32);
END_IF
TSF_T2Fits := RequiredEnd <= Stream.LimitPos;
END_FUNCTION

(* End of the used part of the area. *)
FUNCTION TSF_T2Used : DINT
VAR_IN_OUT
    Stream : TSF_Ts2DiffState;
END_VAR
IF Stream.Open THEN
    TSF_T2Used := Stream.Write + TSF_T2HeaderLen(Stream.IsInt32) + Stream.Pending * TSF_T2RawLen(Stream.IsInt32);
ELSE
    TSF_T2Used := Stream.Write;
END_IF
END_FUNCTION

(* Wraps a value to the stream's width: 32-bit two's complement for INT32. *)
FUNCTION TSF_T2Wrap : LINT
VAR_INPUT
    IsInt32 : BOOL;
    Value : LINT;
END_VAR
IF IsInt32 THEN
    TSF_T2Wrap := DINT_TO_LINT(DWORD_TO_DINT(LWORD_TO_DWORD(LINT_TO_LWORD(Value))));
ELSE
    TSF_T2Wrap := Value;
END_IF
END_FUNCTION

(* Raw delta I of the open block (sign-extended for INT32). *)
FUNCTION TSF_T2RawDelta : LINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Stream : TSF_Ts2DiffState;
END_VAR
VAR_INPUT
    I : DINT;
END_VAR
VAR
    Off : DINT;
END_VAR
Off := Stream.Write + TSF_T2HeaderLen(Stream.IsInt32) + I * TSF_T2RawLen(Stream.IsInt32);
IF Stream.IsInt32 THEN
    TSF_T2RawDelta := DINT_TO_LINT(DWORD_TO_DINT(TSF_GetDWord(Block, Off)));
ELSE
    TSF_T2RawDelta := LWORD_TO_LINT(TSF_GetLWord(Block, Off));
END_IF
END_FUNCTION

(* Delta minus minDeltaBase as unsigned bits of the stream's width. *)
FUNCTION TSF_T2Packed : LWORD
VAR_INPUT
    IsInt32 : BOOL;
    Delta : LINT;
    MinDelta : LINT;
END_VAR
(* LWORD arithmetic: wraps around like Java, never overflows *)
IF IsInt32 THEN
    TSF_T2Packed := (LINT_TO_LWORD(Delta) - LINT_TO_LWORD(MinDelta)) AND 16#00000000FFFFFFFF;
ELSE
    TSF_T2Packed := LINT_TO_LWORD(Delta) - LINT_TO_LWORD(MinDelta);
END_IF
END_FUNCTION

(* Closes the open block: packs the raw deltas in place and writes the block header. *)
FUNCTION TSF_T2CloseBlock : BOOL
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Stream : TSF_Ts2DiffState;
END_VAR
VAR
    HeaderLen : DINT;
    Width : USINT;
    W : USINT;
    I : DINT;
    V : LWORD;
    DataStart : DINT;
    UsedBits : DINT;
    DataLen : DINT;
    Keep : DINT;
    Last : DINT;
    O : DINT;
END_VAR
HeaderLen := TSF_T2HeaderLen(Stream.IsInt32);
Width := 0;
FOR I := 0 TO Stream.Pending - 1 DO
    V := TSF_T2Packed(Stream.IsInt32, TSF_T2RawDelta(Block, Stream, I), Stream.MinDelta);
    W := 64 - TSF_LeadingZeros(V);
    IF W > Width THEN
        Width := W;
    END_IF
END_FOR
DataStart := Stream.Write + HeaderLen;
(* in place: packed value I never reaches beyond raw value I, which was read before *)
IF Width > 0 THEN
    FOR I := 0 TO Stream.Pending - 1 DO
        V := TSF_T2Packed(Stream.IsInt32, TSF_T2RawDelta(Block, Stream, I), Stream.MinDelta);
        TSF_PutBits(Block, DataStart * 8 + I * USINT_TO_DINT(Width), V, Width);
    END_FOR
END_IF
UsedBits := Stream.Pending * USINT_TO_DINT(Width);
DataLen := (UsedBits + 7) / 8;
Keep := UsedBits MOD 8;
IF Keep <> 0 THEN
    (* zero the padding bits of the last byte *)
    Last := DataStart + DataLen - 1;
    TSF_PutByte(Block, Last, TSF_GetByte(Block, Last) AND SHL(BYTE#16#FF, 8 - DINT_TO_USINT(Keep)));
END_IF
O := TSF_PutDWord(Block, Stream.Write, DINT_TO_DWORD(Stream.Pending));
O := TSF_PutDWord(Block, O, USINT_TO_DWORD(Width));
IF Stream.IsInt32 THEN
    O := TSF_PutDWord(Block, O, LWORD_TO_DWORD(LINT_TO_LWORD(Stream.MinDelta)));
    TSF_PutDWord(Block, O, LWORD_TO_DWORD(LINT_TO_LWORD(Stream.First)));
ELSE
    O := TSF_PutLWord(Block, O, LINT_TO_LWORD(Stream.MinDelta));
    TSF_PutLWord(Block, O, LINT_TO_LWORD(Stream.First));
END_IF
Stream.Write := DataStart + DataLen;
Stream.Open := FALSE;
Stream.Pending := 0;
TSF_T2CloseBlock := TRUE;
END_FUNCTION

(* Appends a value (check TSF_T2Fits first). *)
FUNCTION TSF_T2Append : BOOL
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Stream : TSF_Ts2DiffState;
END_VAR
VAR_INPUT
    Value : LINT;
END_VAR
VAR
    V : LINT;
    Delta : LINT;
    RawOff : DINT;
END_VAR
V := TSF_T2Wrap(Stream.IsInt32, Value);
IF NOT Stream.Open THEN
    Stream.Open := TRUE;
    Stream.Pending := 0;
    Stream.First := V;
    Stream.Previous := V;
    IF Stream.IsInt32 THEN
        Stream.MinDelta := 2147483647;
    ELSE
        Stream.MinDelta := LWORD_TO_LINT(16#7FFFFFFFFFFFFFFF);
    END_IF
    TSF_T2Append := TRUE;
    RETURN;
END_IF
(* two's complement wrap-around, like the Java model *)
Delta := TSF_T2Wrap(Stream.IsInt32, LWORD_TO_LINT(LINT_TO_LWORD(V) - LINT_TO_LWORD(Stream.Previous)));
RawOff := Stream.Write + TSF_T2HeaderLen(Stream.IsInt32) + Stream.Pending * TSF_T2RawLen(Stream.IsInt32);
IF Stream.IsInt32 THEN
    TSF_PutDWord(Block, RawOff, LWORD_TO_DWORD(LINT_TO_LWORD(Delta)));
ELSE
    TSF_PutLWord(Block, RawOff, LINT_TO_LWORD(Delta));
END_IF
IF Delta < Stream.MinDelta THEN
    Stream.MinDelta := Delta;
END_IF
Stream.Previous := V;
Stream.Pending := Stream.Pending + 1;
IF Stream.Pending = USINT_TO_DINT(Stream.BlockSize) THEN
    TSF_T2CloseBlock(Block, Stream);
END_IF
TSF_T2Append := TRUE;
END_FUNCTION

(* Closes the open block; returns the end of the stream. *)
FUNCTION TSF_T2Finish : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Stream : TSF_Ts2DiffState;
END_VAR
IF Stream.Open THEN
    TSF_T2CloseBlock(Block, Stream);
END_IF
TSF_T2Finish := Stream.Write;
END_FUNCTION
