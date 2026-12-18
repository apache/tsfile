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
(* Test code: the sample generators of the recording cases, identical to StPatterns.java in the
   reference writer.
   Values are built from integers x 0.125, so every FLOAT/DOUBLE value is exact. *)

(* Generator state of one recording case. *)
TYPE TSF_PatternState :
STRUCT
    (* xorshift32 state, never 0 *)
    Rng : DWORD;
    (* index of the next sample *)
    K : DINT;
    (* the sample computed by TSF_PatternNext *)
    Stamp : LINT;
    Bits : LWORD;
    Finished : BOOL;
END_STRUCT
END_TYPE

(* xorshift32: x ^= x << 13; x ^= x >> 17; x ^= x << 5; returns the new x (unsigned). *)
FUNCTION TSF_Xorshift32 : DWORD
VAR_IN_OUT
    X : DWORD;
END_VAR
X := X XOR SHL(X, 13);
X := X XOR SHR(X, 17);
X := X XOR SHL(X, 5);
TSF_Xorshift32 := X;
END_FUNCTION

FUNCTION TSF_PatternStart : BOOL
VAR_IN_OUT
    G : TSF_PatternState;
END_VAR
VAR_INPUT
    Seed : DWORD;
END_VAR
G.Rng := Seed;
G.K := 0;
G.Stamp := 0;
G.Bits := 0;
G.Finished := FALSE;
TSF_PatternStart := TRUE;
END_FUNCTION

(* Raw bits of a FLOAT value given as LREAL (exact: multiples of 0.125 in range). *)
FUNCTION TSF_FloatBits : LWORD
VAR_INPUT
    Value : LREAL;
END_VAR
VAR
    U : TSF_RealBits;
END_VAR
U.Value := LREAL_TO_REAL(Value);
TSF_FloatBits := DWORD_TO_LWORD(U.Bits);
END_FUNCTION

FUNCTION TSF_DoubleBits : LWORD
VAR_INPUT
    Value : LREAL;
END_VAR
VAR
    U : TSF_LRealBits;
END_VAR
U.Value := Value;
TSF_DoubleBits := U.Bits;
END_FUNCTION

(* base + step * m: BOOLEAN m mod 2 = 1; INT32/INT64 20 + m; FLOAT/DOUBLE 20 + 0.125 m. *)
FUNCTION TSF_StepValueBits : LWORD
VAR_INPUT
    DataType : USINT;
    M : DINT;
END_VAR
CASE DataType OF
    0: TSF_StepValueBits := BOOL_TO_LWORD(M MOD 2 = 1);
    1, 2: TSF_StepValueBits := LINT_TO_LWORD(DINT_TO_LINT(20 + M));
    3: TSF_StepValueBits := TSF_FloatBits(20.0 + 0.125 * DINT_TO_LREAL(M));
ELSE
    TSF_StepValueBits := TSF_DoubleBits(20.0 + 0.125 * DINT_TO_LREAL(M));
END_CASE
END_FUNCTION

(* Noisy value from the next random number(s) (INT64 takes two). *)
FUNCTION TSF_NoisyValueBits : LWORD
VAR_IN_OUT
    G : TSF_PatternState;
END_VAR
VAR_INPUT
    DataType : USINT;
END_VAR
VAR
    Rnd : DWORD;
    R2 : DWORD;
    High : LINT;
    Scaled : LREAL;
END_VAR
Rnd := TSF_Xorshift32(G.Rng);
CASE DataType OF
    0:
        TSF_NoisyValueBits := BOOL_TO_LWORD(Rnd MOD 2 = 1);
    1:
        TSF_NoisyValueBits := LINT_TO_LWORD(DWORD_TO_LINT(Rnd MOD 2001) - 1000);
    2:
        High := DWORD_TO_LINT(Rnd MOD 2001) - 1000;
        R2 := TSF_Xorshift32(G.Rng);
        (* (high << 32) + r2 with r2 unsigned, in LWORD arithmetic like Java *)
        TSF_NoisyValueBits := SHL(LINT_TO_LWORD(High), 32) + DWORD_TO_LWORD(R2);
ELSE
    Scaled := DWORD_TO_LREAL(Rnd MOD 16001) - 8000.0;
    IF DataType = 3 THEN
        TSF_NoisyValueBits := TSF_FloatBits(Scaled * 0.125);
    ELSE
        TSF_NoisyValueBits := TSF_DoubleBits(Scaled * 0.125);
    END_IF
END_CASE
END_FUNCTION

(* Computes sample G.K into G.Stamp and G.Bits (the caller increments G.K after the append).
   Patterns: 1 single, 2 regular, 3 irregular, 4 constant, 5 noisy, 6 fill. *)
FUNCTION TSF_PatternNext : BOOL
VAR_IN_OUT
    G : TSF_PatternState;
END_VAR
VAR_INPUT
    Pattern : USINT;
    DataType : USINT;
END_VAR
VAR
    T0 : LINT;
END_VAR
T0 := LWORD_TO_LINT(TSF_TestVectors.T0);
(* timestamp *)
CASE Pattern OF
    1:
        G.Stamp := T0;
    3:
        IF G.K = 0 THEN
            G.Stamp := T0;
        ELSE
            G.Stamp := G.Stamp + 1000 + DWORD_TO_LINT(TSF_Xorshift32(G.Rng) MOD 500);
        END_IF
ELSE
    G.Stamp := T0 + 1000 * DINT_TO_LINT(G.K);
END_CASE
(* value *)
CASE Pattern OF
    1, 4:
        G.Bits := TSF_StepValueBits(DataType, 0);
    5:
        G.Bits := TSF_NoisyValueBits(G, DataType);
ELSE
    G.Bits := TSF_StepValueBits(DataType, G.K / 60);
END_CASE
TSF_PatternNext := TRUE;
END_FUNCTION
