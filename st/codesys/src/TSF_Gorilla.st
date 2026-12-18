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
(* TsFile PLC writer: GORILLA stream for FLOAT and DOUBLE (port of the Java Gorilla). Works on the raw IEEE bits (FLOAT: low 32 bits). The end
   marker is the standard NaN, followed by 1-8 zero bits (a full zero byte when aligned). *)

FUNCTION TSF_GValueBits : USINT
VAR_INPUT
    IsDouble : BOOL;
END_VAR
IF IsDouble THEN
    TSF_GValueBits := 64;
ELSE
    TSF_GValueBits := 32;
END_IF
END_FUNCTION

(* Bits of the leading-zero and the length field: 6 for DOUBLE, 5 for FLOAT. *)
FUNCTION TSF_GFieldBits : USINT
VAR_INPUT
    IsDouble : BOOL;
END_VAR
IF IsDouble THEN
    TSF_GFieldBits := 6;
ELSE
    TSF_GFieldBits := 5;
END_IF
END_FUNCTION

(* Leading zeros of an XOR within the value width. *)
FUNCTION TSF_GLeading : USINT
VAR_INPUT
    IsDouble : BOOL;
    XorBits : LWORD;
END_VAR
IF IsDouble THEN
    TSF_GLeading := TSF_LeadingZeros(XorBits);
ELSE
    TSF_GLeading := TSF_LeadingZeros(XorBits) - 32;
END_IF
END_FUNCTION

FUNCTION TSF_GInit : BOOL
VAR_IN_OUT
    Stream : TSF_GorillaState;
END_VAR
VAR_INPUT
    Start : DINT;
    LimitPos : DINT;
    IsDouble : BOOL;
END_VAR
Stream.Start := Start;
Stream.LimitBits := LimitPos * 8;
Stream.IsDouble := IsDouble;
Stream.BitPos := Start * 8;
Stream.FirstWritten := FALSE;
Stream.Stored := 0;
Stream.StoredLeading := 255;
Stream.StoredTrailing := 0;
TSF_GInit := TRUE;
END_FUNCTION

FUNCTION TSF_GReset : BOOL
VAR_IN_OUT
    Stream : TSF_GorillaState;
END_VAR
Stream.BitPos := Stream.Start * 8;
Stream.FirstWritten := FALSE;
Stream.Stored := 0;
Stream.StoredLeading := 255;
Stream.StoredTrailing := 0;
TSF_GReset := TRUE;
END_FUNCTION

(* Bits the value would take (Java Gorilla.bitsFor). *)
FUNCTION TSF_GBitsFor : DINT
VAR_IN_OUT
    Stream : TSF_GorillaState;
END_VAR
VAR_INPUT
    Bits : LWORD;
END_VAR
VAR
    ValueBits : USINT;
    XorBits : LWORD;
    Lead : USINT;
    Trail : USINT;
END_VAR
ValueBits := TSF_GValueBits(Stream.IsDouble);
IF NOT Stream.FirstWritten THEN
    TSF_GBitsFor := ValueBits;
    RETURN;
END_IF
XorBits := Stream.Stored XOR Bits;
IF XorBits = 0 THEN
    TSF_GBitsFor := 1;
    RETURN;
END_IF
Lead := TSF_GLeading(Stream.IsDouble, XorBits);
Trail := TSF_TrailingZeros(XorBits);
IF Lead >= Stream.StoredLeading AND Trail >= Stream.StoredTrailing THEN
    TSF_GBitsFor := 2 + USINT_TO_DINT(ValueBits) - USINT_TO_DINT(Stream.StoredLeading)
        - USINT_TO_DINT(Stream.StoredTrailing);
ELSE
    TSF_GBitsFor := 2 + 2 * USINT_TO_DINT(TSF_GFieldBits(Stream.IsDouble)) + USINT_TO_DINT(ValueBits)
        - USINT_TO_DINT(Lead) - USINT_TO_DINT(Trail);
END_IF
END_FUNCTION

(* TRUE if the value fits with room left for a worst-case end marker and the padding. *)
FUNCTION TSF_GFits : BOOL
VAR_IN_OUT
    Stream : TSF_GorillaState;
END_VAR
VAR_INPUT
    Bits : LWORD;
END_VAR
VAR
    Worst : DINT;
END_VAR
Worst := 2 + 2 * USINT_TO_DINT(TSF_GFieldBits(Stream.IsDouble)) + USINT_TO_DINT(TSF_GValueBits(Stream.IsDouble));
TSF_GFits := Stream.BitPos + TSF_GBitsFor(Stream, Bits) + Worst + 8 <= Stream.LimitBits;
END_FUNCTION

(* Appends raw value bits (FLOAT in the low 32 bits). *)
FUNCTION TSF_GAppend : BOOL
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Stream : TSF_GorillaState;
END_VAR
VAR_INPUT
    Bits : LWORD;
END_VAR
VAR
    ValueBits : USINT;
    FieldBits : USINT;
    XorBits : LWORD;
    Lead : USINT;
    Trail : USINT;
    Significant : USINT;
END_VAR
ValueBits := TSF_GValueBits(Stream.IsDouble);
FieldBits := TSF_GFieldBits(Stream.IsDouble);
IF NOT Stream.FirstWritten THEN
    Stream.Stored := Bits;
    Stream.BitPos := TSF_PutBits(Block, Stream.BitPos, Bits, ValueBits);
    Stream.FirstWritten := TRUE;
    TSF_GAppend := TRUE;
    RETURN;
END_IF
XorBits := Stream.Stored XOR Bits;
Stream.Stored := Bits;
IF XorBits = 0 THEN
    Stream.BitPos := TSF_PutBits(Block, Stream.BitPos, 0, 1);
    TSF_GAppend := TRUE;
    RETURN;
END_IF
Lead := TSF_GLeading(Stream.IsDouble, XorBits);
Trail := TSF_TrailingZeros(XorBits);
IF Lead >= Stream.StoredLeading AND Trail >= Stream.StoredTrailing THEN
    Stream.BitPos := TSF_PutBits(Block, Stream.BitPos, 2#10, 2);
    Significant := ValueBits - Stream.StoredLeading - Stream.StoredTrailing;
    Stream.BitPos := TSF_PutBits(Block, Stream.BitPos, SHR(XorBits, Stream.StoredTrailing), Significant);
ELSE
    Stream.BitPos := TSF_PutBits(Block, Stream.BitPos, 2#11, 2);
    Significant := ValueBits - Lead - Trail;
    Stream.BitPos := TSF_PutBits(Block, Stream.BitPos, USINT_TO_LWORD(Lead), FieldBits);
    Stream.BitPos := TSF_PutBits(Block, Stream.BitPos, USINT_TO_LWORD(Significant - 1), FieldBits);
    Stream.BitPos := TSF_PutBits(Block, Stream.BitPos, SHR(XorBits, Trail), Significant);
    Stream.StoredLeading := Lead;
    Stream.StoredTrailing := Trail;
END_IF
TSF_GAppend := TRUE;
END_FUNCTION

(* Appends the end marker and the padding; returns the end of the stream. *)
FUNCTION TSF_GFinish : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Stream : TSF_GorillaState;
END_VAR
IF Stream.IsDouble THEN
    TSF_GAppend(Block, Stream, 16#7FF8000000000000);
ELSE
    TSF_GAppend(Block, Stream, 16#000000007FC00000);
END_IF
Stream.BitPos := TSF_PutBits(Block, Stream.BitPos, 0, 8 - DINT_TO_USINT(Stream.BitPos MOD 8));
TSF_GFinish := Stream.BitPos / 8;
END_FUNCTION

(* End of the used part of the area. *)
FUNCTION TSF_GUsed : DINT
VAR_IN_OUT
    Stream : TSF_GorillaState;
END_VAR
TSF_GUsed := (Stream.BitPos + 7) / 8;
END_FUNCTION
