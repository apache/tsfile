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
(* TsFile PLC writer: byte level writing (port of the Java ByteWriter).
   All offsets are 0-based from the first element of the block, whatever its lower bound.
   Multi-byte values are written big-endian with shifts, independent of the CPU byte order.
   Functions that write return the offset after the written bytes. *)

FUNCTION TSF_PutByte : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Off : DINT;
    Value : BYTE;
END_VAR
Block[LOWER_BOUND(Block, 1) + Off] := Value;
TSF_PutByte := Off + 1;
END_FUNCTION

FUNCTION TSF_GetByte : BYTE
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Off : DINT;
END_VAR
TSF_GetByte := Block[LOWER_BOUND(Block, 1) + Off];
END_FUNCTION

FUNCTION TSF_PutDWord : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Off : DINT;
    Value : DWORD;
END_VAR
VAR
    Base : DINT;
END_VAR
Base := LOWER_BOUND(Block, 1) + Off;
Block[Base] := DWORD_TO_BYTE(SHR(Value, 24));
Block[Base + 1] := DWORD_TO_BYTE(SHR(Value, 16));
Block[Base + 2] := DWORD_TO_BYTE(SHR(Value, 8));
Block[Base + 3] := DWORD_TO_BYTE(Value);
TSF_PutDWord := Off + 4;
END_FUNCTION

FUNCTION TSF_PutLWord : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Off : DINT;
    Value : LWORD;
END_VAR
VAR
    Base : DINT;
    I : DINT;
END_VAR
Base := LOWER_BOUND(Block, 1) + Off;
FOR I := 0 TO 7 DO
    Block[Base + I] := LWORD_TO_BYTE(SHR(Value, (7 - I) * 8));
END_FOR
TSF_PutLWord := Off + 8;
END_FUNCTION

FUNCTION TSF_GetDWord : DWORD
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Off : DINT;
END_VAR
VAR
    Base : DINT;
END_VAR
Base := LOWER_BOUND(Block, 1) + Off;
TSF_GetDWord := SHL(BYTE_TO_DWORD(Block[Base]), 24) OR SHL(BYTE_TO_DWORD(Block[Base + 1]), 16)
    OR SHL(BYTE_TO_DWORD(Block[Base + 2]), 8) OR BYTE_TO_DWORD(Block[Base + 3]);
END_FUNCTION

FUNCTION TSF_GetLWord : LWORD
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Off : DINT;
END_VAR
VAR
    Base : DINT;
    I : DINT;
    V : LWORD;
END_VAR
Base := LOWER_BOUND(Block, 1) + Off;
V := 0;
FOR I := 0 TO 7 DO
    V := SHL(V, 8) OR BYTE_TO_LWORD(Block[Base + I]);
END_FOR
TSF_GetLWord := V;
END_FUNCTION

(* Unsigned varint, minimal length (7 bits per byte, low group first). *)
FUNCTION TSF_PutUvarint : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Off : DINT;
    Value : UDINT;
END_VAR
VAR
    V : UDINT;
    O : DINT;
END_VAR
V := Value;
O := Off;
WHILE V > 16#7F DO
    O := TSF_PutByte(Block, O, UDINT_TO_BYTE((V AND 16#7F) OR 16#80));
    V := SHR(V, 7);
END_WHILE
TSF_PutUvarint := TSF_PutByte(Block, O, UDINT_TO_BYTE(V));
END_FUNCTION

FUNCTION TSF_UvarintSize : DINT
VAR_INPUT
    Value : UDINT;
END_VAR
VAR
    V : UDINT;
    Num : DINT;
END_VAR
V := Value;
Num := 1;
WHILE V > 16#7F DO
    Num := Num + 1;
    V := SHR(V, 7);
END_WHILE
TSF_UvarintSize := Num;
END_FUNCTION

(* Unsigned varint padded to exactly 3 bytes (0 .. TSF_UVARINT3_MAX); used for the size fields
   that are written at init and patched at prepare. *)
FUNCTION TSF_PutUvarint3 : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Off : DINT;
    Value : DINT;
END_VAR
VAR
    V : DWORD;
    Base : DINT;
END_VAR
V := DINT_TO_DWORD(Value);
Base := LOWER_BOUND(Block, 1) + Off;
Block[Base] := DWORD_TO_BYTE((V AND 16#7F) OR 16#80);
Block[Base + 1] := DWORD_TO_BYTE((SHR(V, 7) AND 16#7F) OR 16#80);
Block[Base + 2] := DWORD_TO_BYTE(SHR(V, 14) AND 16#7F);
TSF_PutUvarint3 := Off + 3;
END_FUNCTION

(* Zigzag-length string: length byte (Len << 1) and Len bytes of Text starting at character
   index FromPos (0-based). Length <= TSF_ZSTR_MAX is checked by the caller. *)
FUNCTION TSF_PutZstr : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Off : DINT;
    Text : STRING(254);
    FromPos : INT;
    Length : INT;
END_VAR
VAR
    Base : DINT;
    I : INT;
END_VAR
Base := LOWER_BOUND(Block, 1) + Off;
Block[Base] := INT_TO_BYTE(Length * 2);
FOR I := 0 TO Length - 1 DO
    Block[Base + 1 + I] := Text[FromPos + I];
END_FOR
TSF_PutZstr := Off + 1 + Length;
END_FUNCTION

(* Copies Len bytes inside the block (non-overlapping ranges). *)
FUNCTION TSF_CopyBytes : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Src : DINT;
    Dst : DINT;
    Length : DINT;
END_VAR
VAR
    Lb : DINT;
    I : DINT;
END_VAR
Lb := LOWER_BOUND(Block, 1);
FOR I := 0 TO Length - 1 DO
    Block[Lb + Dst + I] := Block[Lb + Src + I];
END_FOR
TSF_CopyBytes := Dst + Length;
END_FUNCTION


(* Moves Length bytes from Src to Dst inside the block; the ranges may overlap. Returns Dst + Length. *)
FUNCTION TSF_MoveBytes : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Src : DINT;
    Dst : DINT;
    Length : DINT;
END_VAR
VAR
    Lb : DINT;
    I : DINT;
END_VAR
Lb := LOWER_BOUND(Block, 1);
IF Dst > Src THEN
    FOR I := Length - 1 TO 0 BY -1 DO
        Block[Lb + Dst + I] := Block[Lb + Src + I];
    END_FOR
ELSIF Dst < Src THEN
    FOR I := 0 TO Length - 1 DO
        Block[Lb + Dst + I] := Block[Lb + Src + I];
    END_FOR
END_IF
TSF_MoveBytes := Dst + Length;
END_FUNCTION
(* Writes the low Bits bits of Value (1..64) at bit position BitPos, most significant bit
   first (bit 7 of a byte is its first bit). Other bits of the touched bytes are kept.
   Returns the bit position after the written bits. *)
FUNCTION TSF_PutBits : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    BitPos : DINT;
    Value : LWORD;
    Bits : USINT;
END_VAR
VAR
    Lb : DINT;
    Pos : DINT;
    Remaining : USINT;
    Index : DINT;
    Free : USINT;
    Num : USINT;
    Chunk : BYTE;
    Mask : BYTE;
    Shift : USINT;
END_VAR
VAR CONSTANT
    LOW : ARRAY[0..8] OF BYTE := [16#00, 16#01, 16#03, 16#07, 16#0F, 16#1F, 16#3F, 16#7F, 16#FF];
END_VAR
Lb := LOWER_BOUND(Block, 1);
Pos := BitPos;
Remaining := Bits;
WHILE Remaining > 0 DO
    Index := Lb + Pos / 8;
    Free := 8 - DINT_TO_USINT(Pos MOD 8);
    IF Remaining < Free THEN
        Num := Remaining;
    ELSE
        Num := Free;
    END_IF
    Chunk := LWORD_TO_BYTE(SHR(Value, Remaining - Num)) AND LOW[Num];
    Shift := Free - Num;
    Mask := SHL(LOW[Num], Shift);
    Block[Index] := (Block[Index] AND NOT Mask) OR SHL(Chunk, Shift);
    Remaining := Remaining - Num;
    Pos := Pos + Num;
END_WHILE
TSF_PutBits := Pos;
END_FUNCTION

(* Reads Bits bits (1..64) at bit position BitPos, most significant bit first. *)
FUNCTION TSF_GetBits : LWORD
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    BitPos : DINT;
    Bits : USINT;
END_VAR
VAR
    Lb : DINT;
    Pos : DINT;
    Remaining : USINT;
    Free : USINT;
    Num : USINT;
    Chunk : BYTE;
    V : LWORD;
END_VAR
VAR CONSTANT
    LOW : ARRAY[0..8] OF BYTE := [16#00, 16#01, 16#03, 16#07, 16#0F, 16#1F, 16#3F, 16#7F, 16#FF];
END_VAR
Lb := LOWER_BOUND(Block, 1);
Pos := BitPos;
Remaining := Bits;
V := 0;
WHILE Remaining > 0 DO
    Free := 8 - DINT_TO_USINT(Pos MOD 8);
    IF Remaining < Free THEN
        Num := Remaining;
    ELSE
        Num := Free;
    END_IF
    Chunk := SHR(Block[Lb + Pos / 8], Free - Num) AND LOW[Num];
    V := SHL(V, Num) OR BYTE_TO_LWORD(Chunk);
    Remaining := Remaining - Num;
    Pos := Pos + Num;
END_WHILE
TSF_GetBits := V;
END_FUNCTION

(* Number of leading zero bits of a 64-bit value (64 for 0); six steps, constant time. *)
FUNCTION TSF_LeadingZeros : USINT
VAR_INPUT
    Value : LWORD;
END_VAR
VAR
    X : LWORD;
    Num : USINT;
END_VAR
IF Value = 0 THEN
    TSF_LeadingZeros := 64;
    RETURN;
END_IF
X := Value;
Num := 0;
IF (X AND 16#FFFFFFFF00000000) = 0 THEN Num := Num + 32; X := SHL(X, 32); END_IF
IF (X AND 16#FFFF000000000000) = 0 THEN Num := Num + 16; X := SHL(X, 16); END_IF
IF (X AND 16#FF00000000000000) = 0 THEN Num := Num + 8; X := SHL(X, 8); END_IF
IF (X AND 16#F000000000000000) = 0 THEN Num := Num + 4; X := SHL(X, 4); END_IF
IF (X AND 16#C000000000000000) = 0 THEN Num := Num + 2; X := SHL(X, 2); END_IF
IF (X AND 16#8000000000000000) = 0 THEN Num := Num + 1; END_IF
TSF_LeadingZeros := Num;
END_FUNCTION

(* Number of trailing zero bits of a 64-bit value (64 for 0); six steps, constant time. *)
FUNCTION TSF_TrailingZeros : USINT
VAR_INPUT
    Value : LWORD;
END_VAR
VAR
    X : LWORD;
    Num : USINT;
END_VAR
IF Value = 0 THEN
    TSF_TrailingZeros := 64;
    RETURN;
END_IF
X := Value;
Num := 0;
IF (X AND 16#00000000FFFFFFFF) = 0 THEN Num := Num + 32; X := SHR(X, 32); END_IF
IF (X AND 16#000000000000FFFF) = 0 THEN Num := Num + 16; X := SHR(X, 16); END_IF
IF (X AND 16#00000000000000FF) = 0 THEN Num := Num + 8; X := SHR(X, 8); END_IF
IF (X AND 16#000000000000000F) = 0 THEN Num := Num + 4; X := SHR(X, 4); END_IF
IF (X AND 16#0000000000000003) = 0 THEN Num := Num + 2; X := SHR(X, 2); END_IF
IF (X AND 16#0000000000000001) = 0 THEN Num := Num + 1; END_IF
TSF_TrailingZeros := Num;
END_FUNCTION
