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
(* TsFile PLC writer: running statistics (port of the Java Statistics). Serialised exactly like the standard library:
   count (uvarint), start and end time, then per type
   BOOLEAN first, last (1 byte each), sum (int64);
   INT32 min, max, first, last (int32), sum (int64);
   INT64 min, max, first, last (int64), sum (double);
   FLOAT min, max, first, last (float), sum (double);
   DOUBLE min, max, first, last, sum (double).
   Every NaN is written as the canonical NaN, as the standard writer does. *)

FUNCTION TSF_StatsReset : BOOL
VAR_IN_OUT
    Stats : TSF_Stats;
END_VAR
Stats.Count := 0;
Stats.StartTime := 0;
Stats.EndTime := 0;
Stats.MinL := 0;
Stats.MaxL := 0;
Stats.FirstL := 0;
Stats.LastL := 0;
Stats.SumL := 0;
Stats.MinD := 0;
Stats.MaxD := 0;
Stats.FirstD := 0;
Stats.LastD := 0;
Stats.SumD := 0;
TSF_StatsReset := TRUE;
END_FUNCTION

FUNCTION TSF_StatsTime : BOOL
VAR_IN_OUT
    Stats : TSF_Stats;
END_VAR
VAR_INPUT
    Stamp : LINT;
END_VAR
IF Stats.Count = 0 THEN
    Stats.StartTime := Stamp;
END_IF
Stats.EndTime := Stamp;
Stats.Count := Stats.Count + 1;
TSF_StatsTime := TRUE;
END_FUNCTION

FUNCTION TSF_StatsBool : BOOL
VAR_IN_OUT
    Stats : TSF_Stats;
END_VAR
VAR_INPUT
    Stamp : LINT;
    Value : BOOL;
END_VAR
VAR
    X : LINT;
END_VAR
IF Value THEN
    X := 1;
ELSE
    X := 0;
END_IF
IF Stats.Count = 0 THEN
    Stats.FirstL := X;
END_IF
Stats.LastL := X;
Stats.SumL := Stats.SumL + X;
TSF_StatsBool := TSF_StatsTime(Stats, Stamp);
END_FUNCTION

(* INT32 and INT64 values; the INT64 sum is kept as LREAL like the standard library. *)
FUNCTION TSF_StatsLong : BOOL
VAR_IN_OUT
    Stats : TSF_Stats;
END_VAR
VAR_INPUT
    Stamp : LINT;
    Value : LINT;
    IsInt64 : BOOL;
END_VAR
IF Stats.Count = 0 THEN
    Stats.MinL := Value;
    Stats.MaxL := Value;
    Stats.FirstL := Value;
ELSE
    IF Value < Stats.MinL THEN
        Stats.MinL := Value;
    END_IF
    IF Value > Stats.MaxL THEN
        Stats.MaxL := Value;
    END_IF
END_IF
Stats.LastL := Value;
IF IsInt64 THEN
    Stats.SumD := Stats.SumD + LINT_TO_LREAL(Value);
ELSE
    Stats.SumL := Stats.SumL + Value;
END_IF
TSF_StatsLong := TSF_StatsTime(Stats, Stamp);
END_FUNCTION

(* TRUE if the value is a NaN; decided on the bits, because floating-point comparisons with NaN
   are not reliable on every target (Codesys on a WAGO PFC200 evaluates NaN < x as TRUE). *)
FUNCTION TSF_IsNaN : BOOL
VAR_INPUT
    Value : LREAL;
END_VAR
VAR
    U : TSF_LRealBits;
END_VAR
U.Value := Value;
TSF_IsNaN := (U.Bits AND 16#7FF0000000000000) = 16#7FF0000000000000
    AND (U.Bits AND 16#000FFFFFFFFFFFFF) <> 0;
END_FUNCTION

(* FLOAT (widened, exact) and DOUBLE values. Min and max follow Java: a comparison with NaN is
   FALSE, so a NaN never replaces them and nothing replaces a NaN taken as the first value. *)
FUNCTION TSF_StatsDouble : BOOL
VAR_IN_OUT
    Stats : TSF_Stats;
END_VAR
VAR_INPUT
    Stamp : LINT;
    Value : LREAL;
END_VAR
VAR
    Ordered : BOOL;
END_VAR
IF Stats.Count = 0 THEN
    Stats.MinD := Value;
    Stats.MaxD := Value;
    Stats.FirstD := Value;
ELSE
    (* MinD and MaxD are NaN together (only a NaN first value makes them NaN) *)
    Ordered := NOT TSF_IsNaN(Value) AND NOT TSF_IsNaN(Stats.MinD);
    IF Ordered AND Value < Stats.MinD THEN
        Stats.MinD := Value;
    END_IF
    IF Ordered AND Value > Stats.MaxD THEN
        Stats.MaxD := Value;
    END_IF
END_IF
Stats.LastD := Value;
(* the sum starts with the first value, so a first -0.0 keeps its sign (0.0 + -0.0 = 0.0) *)
IF Stats.Count = 0 THEN
    Stats.SumD := Value;
ELSE
    Stats.SumD := Stats.SumD + Value;
END_IF
TSF_StatsDouble := TSF_StatsTime(Stats, Stamp);
END_FUNCTION

(* Bytes of the serialised statistics. *)
FUNCTION TSF_StatsSize : DINT
VAR_IN_OUT
    Stats : TSF_Stats;
END_VAR
VAR_INPUT
    DataType : USINT;
END_VAR
TSF_StatsSize := TSF_UvarintSize(Stats.Count) + 16 + TSF_StatsValueBytes(DataType);
END_FUNCTION

(* Writes a REAL of the statistics as the standard writer does: every NaN as the canonical NaN
   16#7FC00000 (Java Float.floatToIntBits). *)
FUNCTION TSF_PutReal : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Off : DINT;
    Value : REAL;
END_VAR
VAR
    U : TSF_RealBits;
END_VAR
U.Value := Value;
IF (U.Bits AND 16#7F800000) = 16#7F800000 AND (U.Bits AND 16#007FFFFF) <> 0 THEN
    U.Bits := 16#7FC00000;
END_IF
TSF_PutReal := TSF_PutDWord(Block, Off, U.Bits);
END_FUNCTION

(* Writes an LREAL of the statistics as the standard writer does: every NaN as the canonical NaN
   16#7FF8000000000000 (Java Double.doubleToLongBits). *)
FUNCTION TSF_PutLReal : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Off : DINT;
    Value : LREAL;
END_VAR
VAR
    U : TSF_LRealBits;
END_VAR
IF TSF_IsNaN(Value) THEN
    U.Bits := 16#7FF8000000000000;
ELSE
    U.Value := Value;
END_IF
TSF_PutLReal := TSF_PutLWord(Block, Off, U.Bits);
END_FUNCTION

(* Writes the statistics at Off; returns the offset after them. *)
FUNCTION TSF_StatsWrite : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Stats : TSF_Stats;
END_VAR
VAR_INPUT
    Off : DINT;
    DataType : USINT;
END_VAR
VAR
    O : DINT;
END_VAR
O := TSF_PutUvarint(Block, Off, Stats.Count);
O := TSF_PutLWord(Block, O, LINT_TO_LWORD(Stats.StartTime));
O := TSF_PutLWord(Block, O, LINT_TO_LWORD(Stats.EndTime));
CASE DataType OF
    0: (* BOOLEAN *)
        O := TSF_PutByte(Block, O, LINT_TO_BYTE(Stats.FirstL));
        O := TSF_PutByte(Block, O, LINT_TO_BYTE(Stats.LastL));
        O := TSF_PutLWord(Block, O, LINT_TO_LWORD(Stats.SumL));
    1: (* INT32 *)
        O := TSF_PutDWord(Block, O, LWORD_TO_DWORD(LINT_TO_LWORD(Stats.MinL)));
        O := TSF_PutDWord(Block, O, LWORD_TO_DWORD(LINT_TO_LWORD(Stats.MaxL)));
        O := TSF_PutDWord(Block, O, LWORD_TO_DWORD(LINT_TO_LWORD(Stats.FirstL)));
        O := TSF_PutDWord(Block, O, LWORD_TO_DWORD(LINT_TO_LWORD(Stats.LastL)));
        O := TSF_PutLWord(Block, O, LINT_TO_LWORD(Stats.SumL));
    2: (* INT64 *)
        O := TSF_PutLWord(Block, O, LINT_TO_LWORD(Stats.MinL));
        O := TSF_PutLWord(Block, O, LINT_TO_LWORD(Stats.MaxL));
        O := TSF_PutLWord(Block, O, LINT_TO_LWORD(Stats.FirstL));
        O := TSF_PutLWord(Block, O, LINT_TO_LWORD(Stats.LastL));
        O := TSF_PutLReal(Block, O, Stats.SumD);
    3: (* FLOAT: min/max/first/last were FLOAT values, so the conversion back is exact *)
        O := TSF_PutReal(Block, O, LREAL_TO_REAL(Stats.MinD));
        O := TSF_PutReal(Block, O, LREAL_TO_REAL(Stats.MaxD));
        O := TSF_PutReal(Block, O, LREAL_TO_REAL(Stats.FirstD));
        O := TSF_PutReal(Block, O, LREAL_TO_REAL(Stats.LastD));
        O := TSF_PutLReal(Block, O, Stats.SumD);
ELSE (* DOUBLE *)
    O := TSF_PutLReal(Block, O, Stats.MinD);
    O := TSF_PutLReal(Block, O, Stats.MaxD);
    O := TSF_PutLReal(Block, O, Stats.FirstD);
    O := TSF_PutLReal(Block, O, Stats.LastD);
    O := TSF_PutLReal(Block, O, Stats.SumD);
END_CASE
TSF_StatsWrite := O;
END_FUNCTION
