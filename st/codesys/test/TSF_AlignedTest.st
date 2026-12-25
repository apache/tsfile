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
(* Test code: runs the cases of TSF_AlignedTestVectors with the aligned writer and compares with
   the reference writer (StAlignedVectorsTest). Per case: TSF_AlignedInit on a block filled with
   16#A5; the rows (explicit, or computed as StAlignedPatterns.java, MaxRowsPerCycle per cycle);
   TSF_AlignedPrepare; golden cases compare the message byte for byte; then CRC-32 per 256-byte
   window and of the whole message over the segments (MaxCrcBytesPerCycle per cycle); finally
   TSF_AlignedCopyMessage into a buffer whose CRC must equal the message's. The case a_fill_16k
   is also timed: each row is generated first (TSF_ATestGen), then only its sets and
   TSF_AlignedAppendRow are timed (TSF_ATestPut). The case runs TIMING_RUNS times with the same rows
   (the last run is the one checked); every row of the first and the last tenth keeps its shortest
   time, which removes interruptions by other tasks, as the timing case of TSF_TestMain. Results
   reports the longest and the average of these times and the raw peaks.
   Step cases (first, one per cycle): every step is executed and its result and the status after
   it are compared (BadField as TSF_TestCase; 18 = SegCount).
   Usage: call TSF_AlignedTest cyclically (next to TSF_TestMain), set Start; when
   Summary.Finished, read Summary, StepResults and Results. DumpCase = number of a case: its message is
   written to tsf_<name>.tsfile by TSF_TestDump. *)

(* Byte I of the prepared message (walks the segments). *)
FUNCTION TSF_AMsgByte : BYTE
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Writer : TSF_AlignedWriter;
END_VAR
VAR_INPUT
    I : DINT;
END_VAR
VAR
    Seg : USINT;
    Rest : DINT;
END_VAR
Rest := I;
FOR Seg := 1 TO Writer.SegCount DO
    IF Rest < Writer.SegLength[Seg] THEN
        TSF_AMsgByte := TSF_GetByte(Block, Writer.SegStart[Seg] + Rest);
        RETURN;
    END_IF
    Rest := Rest - Writer.SegLength[Seg];
END_FOR
TSF_AMsgByte := 0;
END_FUNCTION

(* One CRC-32 step over byte B. *)
FUNCTION TSF_Crc32Byte : DWORD
VAR_INPUT
    Crc : DWORD;
    B : BYTE;
END_VAR
VAR
    C : DWORD;
    BitNo : INT;
END_VAR
C := Crc XOR BYTE_TO_DWORD(B);
FOR BitNo := 1 TO 8 DO
    IF (C AND 1) <> 0 THEN
        C := SHR(C, 1) XOR 16#EDB88320;
    ELSE
        C := SHR(C, 1);
    END_IF
END_FOR
TSF_Crc32Byte := C;
END_FUNCTION

(* Stages and appends row G.K of an aligned case; returns the result of TSF_AlignedAppendRow. *)
(* Computes row G.K of case CaseNo (as StAlignedPatterns.java) without touching the writer. *)
FUNCTION TSF_ATestGen : BOOL
VAR_IN_OUT
    G : TSF_PatternState;
    Row : TSF_ATestRowData;
END_VAR
VAR_INPUT
    CaseNo : INT;
END_VAR
VAR
    V : TSF_VecAlignedCase;
    Col : TSF_VecAlignedColumn;
    Cell : TSF_VecCell;
    C : INT;
END_VAR
V := TSF_AlignedTestVectors.Cases[CaseNo];
Row.ColumnCount := V.ColumnCount;
IF V.Pattern = 0 THEN
    Row.Stamp := LWORD_TO_LINT(TSF_AlignedTestVectors.Rows[V.RowFirst + DINT_TO_INT(G.K)]);
    FOR C := 1 TO V.ColumnCount DO
        Col := TSF_AlignedTestVectors.Columns[V.ColumnFirst + C - 1];
        Cell := TSF_AlignedTestVectors.Cells[V.CellFirst + DINT_TO_INT(G.K) * V.ColumnCount + C - 1];
        Row.DataType[C] := Col.DataType;
        Row.Present[C] := Cell.Present;
        Row.Bits[C] := Cell.Bits;
    END_FOR
ELSE
    IF V.Pattern = 3 THEN
        IF G.K = 0 THEN
            G.Stamp := LWORD_TO_LINT(TSF_TestVectors.T0);
        ELSE
            G.Stamp := G.Stamp + DINT_TO_LINT(V.Period)
                + DWORD_TO_LINT(TSF_Xorshift32(G.Rng) MOD DINT_TO_DWORD(V.Period / 2));
        END_IF
    ELSE
        G.Stamp := LWORD_TO_LINT(TSF_TestVectors.T0) + DINT_TO_LINT(V.Period) * DINT_TO_LINT(G.K);
    END_IF
    Row.Stamp := G.Stamp;
    FOR C := 1 TO V.ColumnCount DO
        Col := TSF_AlignedTestVectors.Columns[V.ColumnFirst + C - 1];
        Row.DataType[C] := Col.DataType;
        CASE Col.Presence OF
            0: Row.Present[C] := TRUE;
            1: Row.Present[C] := (TSF_Xorshift32(G.Rng) MOD 4) <> 0;
        ELSE
            Row.Present[C] := FALSE;
        END_CASE
        IF Row.Present[C] THEN
            IF V.Pattern = 5 THEN
                Row.Bits[C] := TSF_NoisyValueBits(G, Col.DataType);
            ELSE
                Row.Bits[C] := TSF_StepValueBits(Col.DataType, G.K / 60 + C - 1);
            END_IF
        END_IF
    END_FOR
END_IF
TSF_ATestGen := TRUE;
END_FUNCTION

(* Records a generated row: one set per present value, then TSF_AlignedAppendRow (the timed part).
   With Typed, every value goes through the typed setter of its column (TSF_AlignedSetBool,
   ...SetDInt, ...SetLInt, ...SetReal, ...SetLReal) instead of TSF_AlignedSetBits; a refused set
   is returned instead of appending the row. *)
FUNCTION TSF_ATestPut : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
    Row : TSF_ATestRowData;
END_VAR
VAR_INPUT
    Typed : BOOL;
END_VAR
VAR
    C : INT;
    Code : WORD;
    R : TSF_RealBits;
    L : TSF_LRealBits;
END_VAR
FOR C := 1 TO Row.ColumnCount DO
    IF Row.Present[C] THEN
        IF NOT Typed THEN
            TSF_AlignedSetBits(Writer, Block, INT_TO_USINT(C), Row.DataType[C], Row.Bits[C]);
        ELSE
            CASE Row.DataType[C] OF
                0: Code := TSF_AlignedSetBool(Writer, Block, INT_TO_USINT(C), Row.Bits[C] <> 0);
                1: Code := TSF_AlignedSetDInt(Writer, Block, INT_TO_USINT(C),
                        DWORD_TO_DINT(LWORD_TO_DWORD(Row.Bits[C])));
                2: Code := TSF_AlignedSetLInt(Writer, Block, INT_TO_USINT(C), LWORD_TO_LINT(Row.Bits[C]));
                3:
                    R.Bits := LWORD_TO_DWORD(Row.Bits[C]);
                    Code := TSF_AlignedSetReal(Writer, Block, INT_TO_USINT(C), R.Value);
            ELSE
                L.Bits := Row.Bits[C];
                Code := TSF_AlignedSetLReal(Writer, Block, INT_TO_USINT(C), L.Value);
            END_CASE
            IF Code <> TSF_OK THEN
                TSF_ATestPut := Code;
                RETURN;
            END_IF
        END_IF
    END_IF
END_FOR
TSF_ATestPut := TSF_AlignedAppendRow(Writer, Block, Row.Stamp);
END_FUNCTION

(* CRC-32 of the prepared message over its segments; 0 without a message. *)
FUNCTION TSF_AMessageCrc : DWORD
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Writer : TSF_AlignedWriter;
END_VAR
VAR
    I : DINT;
    C : DWORD;
END_VAR
IF Writer.State <> TSF_PREPARED AND Writer.State <> TSF_LOCKED THEN
    TSF_AMessageCrc := 0;
    RETURN;
END_IF
C := 16#FFFFFFFF;
FOR I := 0 TO Writer.MsgLength - 1 DO
    C := TSF_Crc32Byte(C, TSF_AMsgByte(Block, Writer, I));
END_FOR
TSF_AMessageCrc := C XOR 16#FFFFFFFF;
END_FUNCTION

(* Runs step case CaseNo on Block (Other = a block of another length for Arg = 1). *)
FUNCTION TSF_ATestStepCase : BOOL
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
    Other : ARRAY[*] OF BYTE;
    Res : TSF_TestCase;
END_VAR
VAR_INPUT
    CaseNo : INT;
END_VAR
VAR
    V : TSF_VecAlignedStepCase;
    Step : TSF_VecAlignedStep;
    Def : TSF_AlignedDefinition;
    C : INT;
    K : INT;
    Code : WORD;
    StepNo : INT;
    UseOther : BOOL;
END_VAR
V := TSF_AlignedTestVectors.StepCases[CaseNo];
Def.DevicePath := V.DevicePath;
Def.ColumnCount := INT_TO_USINT(V.ColumnCount);
FOR C := 1 TO MIN(V.ColumnCount, TSF_MAX_COLUMNS) DO
    Def.Name[C] := TSF_AlignedTestVectors.Columns[V.ColumnFirst + C - 1].Name;
    Def.DataType[C] := TSF_AlignedTestVectors.Columns[V.ColumnFirst + C - 1].DataType;
    Def.Weight[C] := TSF_AlignedTestVectors.Columns[V.ColumnFirst + C - 1].Weight;
END_FOR
Def.TimeWeight := V.TimeWeight;
Def.TimeBlockSize := V.TimeBlockSize;
Def.MaxRows := V.MaxRows;
Def.MaxMessageSize := V.MaxMessageSize;
FOR K := 0 TO V.StepCount - 1 DO
    StepNo := K + 1;
    Step := TSF_AlignedTestVectors.Steps[V.StepFirst + K];
    UseOther := Step.Arg = 1 AND Step.Op <> 5;
    CASE Step.Op OF
        1:
            IF UseOther THEN
                Code := TSF_AlignedInit(Writer, Other, Def);
            ELSE
                Code := TSF_AlignedInit(Writer, Block, Def);
            END_IF
        2:
            IF UseOther THEN
                Code := TSF_AlignedAppendRow(Writer, Other, LWORD_TO_LINT(Step.Stamp));
            ELSE
                Code := TSF_AlignedAppendRow(Writer, Block, LWORD_TO_LINT(Step.Stamp));
            END_IF
        3:
            IF UseOther THEN
                Code := TSF_AlignedPrepare(Writer, Other);
            ELSE
                Code := TSF_AlignedPrepare(Writer, Block);
            END_IF
        4: Code := TSF_AlignedLock(Writer, Block);
        5: Code := TSF_AlignedUnlock(Writer, Block);
        6: Code := TSF_AlignedRelease(Writer, Block);
        7:
            IF UseOther THEN
                Code := TSF_AlignedSetBits(Writer, Other, Step.Column, Step.VType, Step.Bits);
            ELSE
                Code := TSF_AlignedSetBits(Writer, Block, Step.Column, Step.VType, Step.Bits);
            END_IF
    END_CASE
    TSF_TestExpect(Res, StepNo, 1, WORD_TO_LWORD(Step.Result), WORD_TO_LWORD(Code));
    TSF_TestExpect(Res, StepNo, 2, USINT_TO_LWORD(Step.State), USINT_TO_LWORD(Writer.State));
    TSF_TestExpect(Res, StepNo, 3, BOOL_TO_LWORD(Step.Busy), BOOL_TO_LWORD(Writer.Busy));
    TSF_TestExpect(Res, StepNo, 4, BOOL_TO_LWORD(Step.Done), BOOL_TO_LWORD(Writer.Done));
    TSF_TestExpect(Res, StepNo, 5, BOOL_TO_LWORD(Step.Error), BOOL_TO_LWORD(Writer.Error));
    TSF_TestExpect(Res, StepNo, 6, WORD_TO_LWORD(Step.ErrorID), WORD_TO_LWORD(Writer.ErrorID));
    TSF_TestExpect(Res, StepNo, 7, BOOL_TO_LWORD(Step.Full), BOOL_TO_LWORD(Writer.Full));
    TSF_TestExpect(Res, StepNo, 8, UDINT_TO_LWORD(Step.RejectedCount), UDINT_TO_LWORD(Writer.RejectedCount));
    TSF_TestExpect(Res, StepNo, 20, UDINT_TO_LWORD(Step.TimeOrderCount), UDINT_TO_LWORD(Writer.TimeOrderCount));
    TSF_TestExpect(Res, StepNo, 9, UDINT_TO_LWORD(Step.RowCount), UDINT_TO_LWORD(Writer.SampleCount));
    IF Writer.State = TSF_PREPARED OR Writer.State = TSF_LOCKED THEN
        TSF_TestExpect(Res, StepNo, 10, DINT_TO_LWORD(Step.MsgLength), DINT_TO_LWORD(Writer.MsgLength));
        TSF_TestExpect(Res, StepNo, 18, USINT_TO_LWORD(Step.SegCount), USINT_TO_LWORD(Writer.SegCount));
    ELSE
        TSF_TestExpect(Res, StepNo, 10, DINT_TO_LWORD(Step.MsgLength), 0);
        TSF_TestExpect(Res, StepNo, 18, USINT_TO_LWORD(Step.SegCount), 0);
    END_IF
    TSF_TestExpect(Res, StepNo, 11, DWORD_TO_LWORD(Step.Crc), DWORD_TO_LWORD(TSF_AMessageCrc(Block, Writer)));
END_FOR
Res.MsgLength := Writer.MsgLength;
Res.SampleCount := Writer.SampleCount;
Res.RejectedCount := Writer.RejectedCount;
Res.Passed := Res.FirstBadStep < 0;
Res.Ran := TRUE;
TSF_ATestStepCase := Res.Passed;
END_FUNCTION

PROGRAM TSF_AlignedTest
VAR_INPUT
    (* rising edge: run all cases *)
    Start : BOOL;
    (* case whose message is written to tsf_<name>.tsfile, 0 = none *)
    DumpCase : INT;
    MaxRowsPerCycle : DINT := 50;
    MaxCrcBytesPerCycle : DINT := 512;
END_VAR
VAR_OUTPUT
    Summary : TSF_TestSummary;
    StepResults : ARRAY[1..TSF_AlignedTestVectors.STEP_CASE_COUNT] OF TSF_TestCase;
    Results : ARRAY[1..TSF_AlignedTestVectors.CASE_COUNT] OF TSF_TestCase;
    (* memory of one aligned writer instance in bytes *)
    WriterSize : DINT;
    DumpDone : BOOL;
    DumpError : BOOL;
END_VAR
VAR
    StartTrig : R_TRIG;
    (* 0 idle, 10 step case, 1 case start, 2 rows, 3 prepare, 4 CRCs, 5 copy and evaluate, 6 dump,
       7 finished *)
    Phase : INT;
    CaseNo : INT;
    StepCaseNo : INT;
    Other : ARRAY[0..63] OF BYTE;
    V : TSF_VecAlignedCase;
    SC : TSF_VecAlignedStepCase;
    Def : TSF_AlignedDefinition;
    EmptyDef : TSF_AlignedDefinition;
    Writer : TSF_AlignedWriter;
    EmptyWriter : TSF_AlignedWriter;
    EmptyResult : TSF_TestCase;
    Block1k : ARRAY[0..1023] OF BYTE;
    Block4k : ARRAY[0..4095] OF BYTE;
    Block16k : ARRAY[0..16383] OF BYTE;
    Msg : ARRAY[0..16383] OF BYTE;
    Gen : TSF_PatternState;
    Code : WORD;
    I : DINT;
    C : INT;
    Num : DINT;
    Pos : DINT;
    Stop : DINT;
    WindowCrc : DWORD;
    TotalCrc : DWORD;
    CopyCrc : DWORD;
    Window : DINT;
    CopyLength : DINT;
    Finished : BOOL;
    (* timing of a_fill_16k *)
    Row : TSF_ATestRowData;
    T0 : LWORD;
    Us : LREAL;
    Tenth : DINT;
    RowNo : DINT;
    Index : DINT;
    TimingPass : INT;
    EmptyUs : ARRAY[1..1000] OF REAL;
    FullUs : ARRAY[1..1000] OF REAL;
    Dump : TSF_TestDump;
    DumpName : STRING(63);
    DumpBuffer : ARRAY[1..3] OF POINTER TO BYTE;
    DumpLength : ARRAY[1..3] OF DINT;
END_VAR
VAR CONSTANT
    TIMING_RUNS : INT := 5;
END_VAR

StartTrig(CLK := Start);
IF StartTrig.Q THEN
    Summary.Finished := FALSE;
    Summary.Passed := 0;
    Summary.Failed := 0;
    Summary.Skipped := 0;
    DumpDone := FALSE;
    DumpError := FALSE;
    FOR CaseNo := 1 TO TSF_AlignedTestVectors.CASE_COUNT DO
        Results[CaseNo] := EmptyResult;
        Results[CaseNo].Name := TSF_AlignedTestVectors.Cases[CaseNo].Name;
        Results[CaseNo].FirstBadStep := -1;
        Results[CaseNo].FirstBadWindow := -1;
        Results[CaseNo].FirstBadByte := -1;
    END_FOR
    FOR StepCaseNo := 1 TO TSF_AlignedTestVectors.STEP_CASE_COUNT DO
        StepResults[StepCaseNo] := EmptyResult;
        StepResults[StepCaseNo].Name := TSF_AlignedTestVectors.StepCases[StepCaseNo].Name;
        StepResults[StepCaseNo].FirstBadStep := -1;
        StepResults[StepCaseNo].FirstBadWindow := -1;
        StepResults[StepCaseNo].FirstBadByte := -1;
    END_FOR
    WriterSize := SIZEOF(Writer);
    TimingPass := 0;
    CaseNo := 1;
    StepCaseNo := 1;
    Phase := 10;
END_IF

CASE Phase OF
    10: (* one step case per cycle *)
        Writer := EmptyWriter;
        FOR I := 0 TO 4095 DO Block4k[I] := 16#A5; END_FOR
        SC := TSF_AlignedTestVectors.StepCases[StepCaseNo];
        (* more columns than configured: skipped, unless the case expects TSF_AlignedInit to
           refuse the column count (those run with the first TSF_MAX_COLUMNS columns) *)
        IF SC.ColumnCount > TSF_MAX_COLUMNS
                AND TSF_AlignedTestVectors.Steps[SC.StepFirst].Result <> TSF_E_BAD_COLUMN_COUNT THEN
            StepResults[StepCaseNo].Ran := TRUE;
            StepResults[StepCaseNo].Skipped := TRUE;
            Summary.Skipped := Summary.Skipped + 1;
        ELSE
            IF SC.BlockSize = 4096 THEN
                TSF_ATestStepCase(Writer, Block4k, Other, StepResults[StepCaseNo], StepCaseNo);
            ELSE
                StepResults[StepCaseNo].Ran := TRUE;
                StepResults[StepCaseNo].BadField := 12;
                StepResults[StepCaseNo].FirstBadStep := 0;
            END_IF
            IF StepResults[StepCaseNo].Passed THEN
                Summary.Passed := Summary.Passed + 1;
            ELSE
                Summary.Failed := Summary.Failed + 1;
            END_IF
        END_IF
        IF StepCaseNo < TSF_AlignedTestVectors.STEP_CASE_COUNT THEN
            StepCaseNo := StepCaseNo + 1;
        ELSE
            Phase := 1;
        END_IF

    1: (* case start: definition, block, init *)
        V := TSF_AlignedTestVectors.Cases[CaseNo];
        IF V.ColumnCount > TSF_MAX_COLUMNS THEN
            (* more columns than configured: skipped before any array is filled *)
            Results[CaseNo].Ran := TRUE;
            Results[CaseNo].Skipped := TRUE;
            Summary.Skipped := Summary.Skipped + 1;
            IF CaseNo < TSF_AlignedTestVectors.CASE_COUNT THEN
                CaseNo := CaseNo + 1;
            ELSE
                Phase := 7;
            END_IF
            RETURN;
        END_IF
        Writer := EmptyWriter;
        Def := EmptyDef;
        Def.DevicePath := V.DevicePath;
        Def.ColumnCount := INT_TO_USINT(V.ColumnCount);
        FOR C := 1 TO V.ColumnCount DO
            Def.Name[C] := TSF_AlignedTestVectors.Columns[V.ColumnFirst + C - 1].Name;
            Def.DataType[C] := TSF_AlignedTestVectors.Columns[V.ColumnFirst + C - 1].DataType;
        END_FOR
        TSF_PatternStart(Gen, V.Seed);
        IF V.Seed = 0 THEN
            Gen.Rng := 1;   (* explicit cases draw no random numbers *)
        END_IF
        Tenth := UDINT_TO_DINT(V.RowCount) / 10;
        IF V.Name = 'a_fill_16k' AND TimingPass = 0 THEN
            TimingPass := 1;
            FOR I := 1 TO 1000 DO
                EmptyUs[I] := 1.0E9;
                FullUs[I] := 1.0E9;
            END_FOR
        END_IF
        CASE V.BlockSize OF
            1024:
                FOR I := 0 TO 1023 DO Block1k[I] := 16#A5; END_FOR
                Code := TSF_AlignedInit(Writer, Block1k, Def);
            4096:
                FOR I := 0 TO 4095 DO Block4k[I] := 16#A5; END_FOR
                Code := TSF_AlignedInit(Writer, Block4k, Def);
            16384:
                FOR I := 0 TO 16383 DO Block16k[I] := 16#A5; END_FOR
                Code := TSF_AlignedInit(Writer, Block16k, Def);
        ELSE
            Results[CaseNo].BadField := 12;
            Results[CaseNo].Got := DINT_TO_LWORD(V.BlockSize);
            Results[CaseNo].FirstBadStep := 0;
            Code := 16#FFFF;
        END_CASE
        IF Code = TSF_OK THEN
            Phase := 2;
        ELSE
            IF Code <> 16#FFFF THEN
                TSF_TestExpect(Results[CaseNo], 0, 1, 0, WORD_TO_LWORD(Code));
            END_IF
            Phase := 5;
        END_IF

    2: (* rows *)
        FOR Num := 1 TO MaxRowsPerCycle DO
            Finished := FALSE;
            IF V.Count > 0 AND Gen.K >= V.Count THEN
                Finished := TRUE;
            ELSIF Gen.K >= 2000000 THEN
                TSF_TestExpect(Results[CaseNo], 0, 13, 0, DINT_TO_LWORD(Gen.K));
                Finished := TRUE;
            END_IF
            IF Finished THEN
                Phase := 3;
                EXIT;
            END_IF
            TSF_ATestGen(Gen, Row, CaseNo);
            T0 := TSF_TestNowNs();
            CASE V.BlockSize OF
                1024: Code := TSF_ATestPut(Writer, Block1k, Row, V.Typed);
                4096: Code := TSF_ATestPut(Writer, Block4k, Row, V.Typed);
            ELSE
                Code := TSF_ATestPut(Writer, Block16k, Row, V.Typed);
            END_CASE
            Us := LWORD_TO_LREAL(TSF_TestNowNs() - T0) / 1000.0;
            IF TimingPass > 0 AND Code = TSF_OK THEN
                (* the windows count accepted rows: Gen.K also counts rejected attempts *)
                RowNo := UDINT_TO_DINT(Writer.SampleCount) - 1;
                IF RowNo < Tenth THEN
                    Index := RowNo + 1;
                    IF Us > Results[CaseNo].PeakAppendUsEmpty THEN
                        Results[CaseNo].PeakAppendUsEmpty := Us;
                    END_IF
                    IF Index <= 1000 AND Us < REAL_TO_LREAL(EmptyUs[Index]) THEN
                        EmptyUs[Index] := LREAL_TO_REAL(Us);
                    END_IF
                ELSIF RowNo >= UDINT_TO_DINT(V.RowCount) - Tenth THEN
                    Index := RowNo - (UDINT_TO_DINT(V.RowCount) - Tenth) + 1;
                    IF Us > Results[CaseNo].PeakAppendUsFull THEN
                        Results[CaseNo].PeakAppendUsFull := Us;
                    END_IF
                    IF Index <= 1000 AND Us < REAL_TO_LREAL(FullUs[Index]) THEN
                        FullUs[Index] := LREAL_TO_REAL(Us);
                    END_IF
                END_IF
            END_IF
            Gen.K := Gen.K + 1;
            IF Code = TSF_E_REJECTED_FULL AND V.Count = 0 THEN
                Phase := 3;
                EXIT;
            END_IF
        END_FOR
        (* a_fill_16k: TIMING_RUNS runs with the same rows; the last one is checked *)
        IF Phase = 3 AND TimingPass > 0 AND TimingPass < TIMING_RUNS
                AND Results[CaseNo].FirstBadStep < 0 THEN
            TimingPass := TimingPass + 1;
            Phase := 1;
        END_IF

    3: (* prepare, golden bytes *)
        CASE V.BlockSize OF
            1024: Code := TSF_AlignedPrepare(Writer, Block1k);
            4096: Code := TSF_AlignedPrepare(Writer, Block4k);
        ELSE
            Code := TSF_AlignedPrepare(Writer, Block16k);
        END_CASE
        TSF_TestExpect(Results[CaseNo], 0, 1, 0, WORD_TO_LWORD(Code));
        IF TimingPass > 0 THEN
            (* fewer than 10 accepted rows: no tenth to time *)
            Results[CaseNo].TimingMeasured := Tenth > 0;
            TSF_TestTimingStats(Times := EmptyUs, Count := Tenth,
                MaxUs => Results[CaseNo].MaxAppendUsEmpty, AvgUs => Results[CaseNo].AvgAppendUsEmpty);
            TSF_TestTimingStats(Times := FullUs, Count := Tenth,
                MaxUs => Results[CaseNo].MaxAppendUsFull, AvgUs => Results[CaseNo].AvgAppendUsFull);
            TimingPass := 0;
        END_IF
        IF Code = TSF_OK AND V.GoldenLength > 0 THEN
            FOR I := 0 TO Writer.MsgLength - 1 DO
                IF I >= V.GoldenLength THEN
                    Results[CaseNo].FirstBadByte := I;
                    EXIT;
                END_IF
                CASE V.BlockSize OF
                    1024: Num := BYTE_TO_DINT(TSF_AMsgByte(Block1k, Writer, I));
                    4096: Num := BYTE_TO_DINT(TSF_AMsgByte(Block4k, Writer, I));
                ELSE
                    Num := BYTE_TO_DINT(TSF_AMsgByte(Block16k, Writer, I));
                END_CASE
                IF Num <> BYTE_TO_DINT(TSF_AlignedTestVectors.Golden[V.GoldenFirst + DINT_TO_INT(I)]) THEN
                    Results[CaseNo].FirstBadByte := I;
                    EXIT;
                END_IF
            END_FOR
        END_IF
        Pos := 0;
        Window := 0;
        WindowCrc := 16#FFFFFFFF;
        TotalCrc := 16#FFFFFFFF;
        IF Code = TSF_OK THEN
            Phase := 4;
        ELSE
            Phase := 5;
        END_IF

    4: (* CRC per window and of the whole message, over the segments *)
        Stop := Pos + MaxCrcBytesPerCycle;
        IF Stop > Writer.MsgLength THEN
            Stop := Writer.MsgLength;
        END_IF
        WHILE Pos < Stop DO
            CASE V.BlockSize OF
                1024: Code := BYTE_TO_WORD(TSF_AMsgByte(Block1k, Writer, Pos));
                4096: Code := BYTE_TO_WORD(TSF_AMsgByte(Block4k, Writer, Pos));
            ELSE
                Code := BYTE_TO_WORD(TSF_AMsgByte(Block16k, Writer, Pos));
            END_CASE
            WindowCrc := TSF_Crc32Byte(WindowCrc, WORD_TO_BYTE(Code));
            TotalCrc := TSF_Crc32Byte(TotalCrc, WORD_TO_BYTE(Code));
            Pos := Pos + 1;
            IF Pos MOD TSF_TestVectors.WINDOW = 0 OR Pos = Writer.MsgLength THEN
                IF Window >= V.WindowCount THEN
                    IF Results[CaseNo].FirstBadWindow < 0 THEN
                        Results[CaseNo].FirstBadWindow := Window;
                    END_IF
                ELSIF (WindowCrc XOR 16#FFFFFFFF) <> TSF_AlignedTestVectors.Windows[V.WindowFirst + DINT_TO_INT(Window)] THEN
                    IF Results[CaseNo].FirstBadWindow < 0 THEN
                        Results[CaseNo].FirstBadWindow := Window;
                    END_IF
                END_IF
                Window := Window + 1;
                WindowCrc := 16#FFFFFFFF;
            END_IF
        END_WHILE
        IF Pos >= Writer.MsgLength THEN
            TotalCrc := TotalCrc XOR 16#FFFFFFFF;
            Phase := 5;
        END_IF

    5: (* copy, evaluate *)
        IF Writer.State = TSF_PREPARED THEN
            CASE V.BlockSize OF
                1024: Code := TSF_AlignedCopyMessage(Writer := Writer, Block := Block1k, Dest := Msg, Length => CopyLength);
                4096: Code := TSF_AlignedCopyMessage(Writer := Writer, Block := Block4k, Dest := Msg, Length => CopyLength);
            ELSE
                Code := TSF_AlignedCopyMessage(Writer := Writer, Block := Block16k, Dest := Msg, Length => CopyLength);
            END_CASE
            TSF_TestExpect(Results[CaseNo], 0, 14, 0, WORD_TO_LWORD(Code));
            TSF_TestExpect(Results[CaseNo], 0, 15, DINT_TO_LWORD(Writer.MsgLength), DINT_TO_LWORD(CopyLength));
            CopyCrc := 16#FFFFFFFF;
            FOR I := 0 TO CopyLength - 1 DO
                CopyCrc := TSF_Crc32Byte(CopyCrc, Msg[I]);
            END_FOR
            TSF_TestExpect(Results[CaseNo], 0, 19, DWORD_TO_LWORD(TotalCrc), DWORD_TO_LWORD(CopyCrc XOR 16#FFFFFFFF));
            TSF_TestExpect(Results[CaseNo], 0, 10, DINT_TO_LWORD(V.MsgLength), DINT_TO_LWORD(Writer.MsgLength));
            TSF_TestExpect(Results[CaseNo], 0, 9, UDINT_TO_LWORD(V.RowCount), UDINT_TO_LWORD(Writer.SampleCount));
            TSF_TestExpect(Results[CaseNo], 0, 8, UDINT_TO_LWORD(V.RejectedCount), UDINT_TO_LWORD(Writer.RejectedCount));
            TSF_TestExpect(Results[CaseNo], 0, 18, USINT_TO_LWORD(V.SegCount), USINT_TO_LWORD(Writer.SegCount));
            TSF_TestExpect(Results[CaseNo], 0, 11, DWORD_TO_LWORD(V.Crc), DWORD_TO_LWORD(TotalCrc));
        END_IF
        Results[CaseNo].MsgLength := Writer.MsgLength;
        Results[CaseNo].SampleCount := Writer.SampleCount;
        Results[CaseNo].RejectedCount := Writer.RejectedCount;
        Results[CaseNo].Passed := Results[CaseNo].FirstBadStep < 0 AND Results[CaseNo].FirstBadWindow < 0
            AND Results[CaseNo].FirstBadByte < 0;
        Results[CaseNo].Ran := TRUE;
        IF Results[CaseNo].Passed THEN
            Summary.Passed := Summary.Passed + 1;
        ELSE
            Summary.Failed := Summary.Failed + 1;
        END_IF
        IF CaseNo = DumpCase AND Writer.State = TSF_PREPARED THEN
            DumpName := CONCAT(CONCAT('tsf_', V.Name), '.tsfile');
            (* TSF_TestDump writes three pieces: the copied message in thirds *)
            DumpLength[1] := CopyLength / 3;
            DumpLength[2] := CopyLength / 3;
            DumpLength[3] := CopyLength - 2 * (CopyLength / 3);
            DumpBuffer[1] := ADR(Msg[0]);
            DumpBuffer[2] := ADR(Msg[DumpLength[1]]);
            DumpBuffer[3] := ADR(Msg[DumpLength[1] + DumpLength[2]]);
            Dump(Start := TRUE, Reset := TRUE, FileName := DumpName, Buffer := DumpBuffer, Length := DumpLength);
            Phase := 6;
        ELSIF CaseNo < TSF_AlignedTestVectors.CASE_COUNT THEN
            CaseNo := CaseNo + 1;
            Phase := 1;
        ELSE
            Phase := 7;
        END_IF

    6: (* dump *)
        Dump(Start := FALSE, Reset := FALSE);
        IF NOT Dump.Busy THEN
            DumpDone := Dump.Done;
            DumpError := Dump.Error;
            Dump(Start := FALSE, Reset := TRUE);
            IF CaseNo < TSF_AlignedTestVectors.CASE_COUNT THEN
                CaseNo := CaseNo + 1;
                Phase := 1;
            ELSE
                Phase := 7;
            END_IF
        END_IF

    7:
        Summary.Finished := TRUE;
        Phase := 0;
END_CASE
END_PROGRAM
