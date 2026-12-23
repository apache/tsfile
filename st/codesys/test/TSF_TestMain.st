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
(* Test code: runs the cases of TSF_TestVectors and compares with the reference writer.
   Step cases: every step is executed and its result and the status after it are compared;
   golden cases also compare the message byte for byte with the golden file.
   Recording cases: samples from TSF_TestPatterns (MaxSamplesPerCycle per cycle), prepare,
   CRC-32 per 256-byte window and of the whole message (MaxCrcBytesPerCycle per cycle),
   compared with the counts and CRCs of the vectors.
   Timing case: DOUBLE, noisy values, 16 KB block, time block size 32; every
   TSF_AppendLReal is timed. A first pass counts the samples N that fit; TIMING_RUNS passes with
   the same samples time them, and every sample of the first N/10 (empty block) and the last N/10
   (nearly full) keeps its shortest time, which removes interruptions by other tasks. Timing
   reports the longest and the average of these times and the raw peak (Passed: longest full
   <= 2 x longest empty; not counted in Summary).
   Usage: call TSF_TestMain cyclically, set Start; when Summary.Finished, read Summary,
   Results (step cases) and RecResults (recording cases). DumpCase / DumpRecording = number of
   a case: its message (state after the case) is written to tsf_<name>.tsfile by TSF_TestDump
   (TSF_TestSys.st: CAA File on Codesys, Tc2_System on TwinCAT). *)

(* Appends one sample given as raw bits with the append function of VType. *)
FUNCTION TSF_TestAppend : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    VType : USINT;
    Stamp : LINT;
    Bits : LWORD;
END_VAR
VAR
    RealBits : TSF_RealBits;
    LRealBits : TSF_LRealBits;
END_VAR
CASE VType OF
    0:
        TSF_TestAppend := TSF_AppendBool(Writer, Block, Stamp, Bits <> 0);
    1:
        TSF_TestAppend := TSF_AppendDInt(Writer, Block, Stamp, DWORD_TO_DINT(LWORD_TO_DWORD(Bits)));
    2:
        TSF_TestAppend := TSF_AppendLInt(Writer, Block, Stamp, LWORD_TO_LINT(Bits));
    3:
        RealBits.Bits := LWORD_TO_DWORD(Bits);
        TSF_TestAppend := TSF_AppendReal(Writer, Block, Stamp, RealBits.Value);
ELSE
    LRealBits.Bits := Bits;
    TSF_TestAppend := TSF_AppendLReal(Writer, Block, Stamp, LRealBits.Value);
END_CASE
END_FUNCTION

(* Executes one step on the writer; Other is a block of another length (Arg = 1). *)
FUNCTION TSF_TestDoStep : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
    Other : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    VecStep : TSF_VecStep;
    Definition : TSF_Definition;
END_VAR
VAR
    UseOther : BOOL;
END_VAR
UseOther := VecStep.Arg = 1 AND VecStep.Op >= 1 AND VecStep.Op <= 3;
CASE VecStep.Op OF
    1:
        IF UseOther THEN
            TSF_TestDoStep := TSF_Init(Writer, Other, Definition);
        ELSE
            TSF_TestDoStep := TSF_Init(Writer, Block, Definition);
        END_IF
    2:
        IF UseOther THEN
            TSF_TestDoStep := TSF_TestAppend(Writer, Other, VecStep.VType, LWORD_TO_LINT(VecStep.Stamp), VecStep.Bits);
        ELSE
            TSF_TestDoStep := TSF_TestAppend(Writer, Block, VecStep.VType, LWORD_TO_LINT(VecStep.Stamp), VecStep.Bits);
        END_IF
    3:
        IF UseOther THEN
            TSF_TestDoStep := TSF_Prepare(Writer, Other);
        ELSE
            TSF_TestDoStep := TSF_Prepare(Writer, Block);
        END_IF
    4:
        TSF_TestDoStep := TSF_Lock(Writer, Block);
    5:
        TSF_TestDoStep := TSF_Unlock(Writer, Block);
    6:
        TSF_TestDoStep := TSF_Release(Writer, Block);
ELSE
    TSF_TestDoStep := 16#FFFF;
END_CASE
END_FUNCTION

(* Records the first difference in R; returns TRUE if Got = Expected. *)
FUNCTION TSF_TestExpect : BOOL
VAR_IN_OUT
    Res : TSF_TestCase;
END_VAR
VAR_INPUT
    StepNo : INT;
    Field : USINT;
    Expected : LWORD;
    Got : LWORD;
END_VAR
TSF_TestExpect := Expected = Got;
IF Expected <> Got AND Res.FirstBadStep < 0 THEN
    Res.FirstBadStep := StepNo;
    Res.BadField := Field;
    Res.Expected := Expected;
    Res.Got := Got;
END_IF
END_FUNCTION

(* Compares the result and the status after a step; returns TRUE if all equal. *)
FUNCTION TSF_TestCheckStep : BOOL
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Writer : TSF_Writer;
    Res : TSF_TestCase;
END_VAR
VAR_INPUT
    StepNo : INT;
    VecStep : TSF_VecStep;
    Result : WORD;
END_VAR
VAR
    Ok : BOOL;
END_VAR
Ok := TSF_TestExpect(Res, StepNo, 1, WORD_TO_LWORD(VecStep.Result), WORD_TO_LWORD(Result));
Ok := TSF_TestExpect(Res, StepNo, 2, USINT_TO_LWORD(VecStep.State), USINT_TO_LWORD(Writer.State)) AND Ok;
Ok := TSF_TestExpect(Res, StepNo, 3, BOOL_TO_LWORD(VecStep.Busy), BOOL_TO_LWORD(Writer.Busy)) AND Ok;
Ok := TSF_TestExpect(Res, StepNo, 4, BOOL_TO_LWORD(VecStep.Done), BOOL_TO_LWORD(Writer.Done)) AND Ok;
Ok := TSF_TestExpect(Res, StepNo, 5, BOOL_TO_LWORD(VecStep.Error), BOOL_TO_LWORD(Writer.Error)) AND Ok;
Ok := TSF_TestExpect(Res, StepNo, 6, WORD_TO_LWORD(VecStep.ErrorID), WORD_TO_LWORD(Writer.ErrorID)) AND Ok;
Ok := TSF_TestExpect(Res, StepNo, 7, BOOL_TO_LWORD(VecStep.Full), BOOL_TO_LWORD(Writer.Full)) AND Ok;
Ok := TSF_TestExpect(Res, StepNo, 8, UDINT_TO_LWORD(VecStep.RejectedCount), UDINT_TO_LWORD(Writer.RejectedCount)) AND Ok;
Ok := TSF_TestExpect(Res, StepNo, 20, UDINT_TO_LWORD(VecStep.TimeOrderCount), UDINT_TO_LWORD(Writer.TimeOrderCount)) AND Ok;
Ok := TSF_TestExpect(Res, StepNo, 9, UDINT_TO_LWORD(VecStep.SampleCount), UDINT_TO_LWORD(Writer.SampleCount)) AND Ok;
IF Writer.State = TSF_PREPARED OR Writer.State = TSF_LOCKED THEN
    Ok := TSF_TestExpect(Res, StepNo, 10, DINT_TO_LWORD(VecStep.MsgLength), DINT_TO_LWORD(Writer.MsgLength)) AND Ok;
ELSE
    (* the reference reports no message length outside Prepared and Locked *)
    Ok := TSF_TestExpect(Res, StepNo, 10, DINT_TO_LWORD(VecStep.MsgLength), 0) AND Ok;
END_IF
Ok := TSF_TestExpect(Res, StepNo, 11, DWORD_TO_LWORD(VecStep.Crc), DWORD_TO_LWORD(TSF_MessageCrc(Block, Writer))) AND Ok;
TSF_TestCheckStep := Ok;
END_FUNCTION

(* Compares the message with the golden bytes TSF_TestVectors.Golden[First ..]; returns the
   first differing message offset, -1 if equal. *)
FUNCTION TSF_TestCompareGolden : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Writer : TSF_Writer;
END_VAR
VAR_INPUT
    First : INT;
    Length : INT;
END_VAR
VAR
    Num : DINT;
    I : DINT;
END_VAR
Num := Writer.MsgLength;
IF Length < Num THEN
    Num := Length;
END_IF
FOR I := 0 TO Num - 1 DO
    IF TSF_MsgByte(Block, Writer, I) <> TSF_TestVectors.Golden[First + DINT_TO_INT(I)] THEN
        TSF_TestCompareGolden := I;
        RETURN;
    END_IF
END_FOR
IF Writer.MsgLength <> Length THEN
    TSF_TestCompareGolden := Num;
ELSE
    TSF_TestCompareGolden := -1;
END_IF
END_FUNCTION

(* Runs step case CaseNo completely on Block; the result goes to R. *)
(* TSF_CopyMessage on a prepared golden message: the copy equals the message, and a
   buffer smaller than the message is refused with 16#8501. BadField 14 result, 15 Length,
   16 copied byte (Expected = message byte, Got = copied byte), 17 refusal code. *)
FUNCTION TSF_TestCopyCheck : BOOL
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
    Res : TSF_TestCase;
END_VAR
VAR_INPUT
    StepNo : INT;
END_VAR
VAR
    CopyBuf : ARRAY[0..255] OF BYTE;
    Small : ARRAY[0..15] OF BYTE;
    Code : WORD;
    Length : DINT;
    I : DINT;
    Ok : BOOL;
END_VAR
Code := TSF_CopyMessage(Writer := Writer, Block := Block, Dest := CopyBuf, Length => Length);
Ok := TSF_TestExpect(Res, StepNo, 14, 0, WORD_TO_LWORD(Code));
Ok := TSF_TestExpect(Res, StepNo, 15, DINT_TO_LWORD(Writer.MsgLength), DINT_TO_LWORD(Length)) AND Ok;
IF Ok THEN
    FOR I := 0 TO Length - 1 DO
        IF CopyBuf[I] <> TSF_MsgByte(Block, Writer, I) THEN
            Ok := TSF_TestExpect(Res, StepNo, 16, BYTE_TO_LWORD(TSF_MsgByte(Block, Writer, I)),
                BYTE_TO_LWORD(CopyBuf[I]));
            EXIT;
        END_IF
    END_FOR
END_IF
Code := TSF_CopyMessage(Writer := Writer, Block := Block, Dest := Small, Length => Length);
Ok := TSF_TestExpect(Res, StepNo, 17, 16#8501, WORD_TO_LWORD(Code)) AND Ok;
TSF_TestCopyCheck := Ok;
END_FUNCTION

FUNCTION TSF_TestRunStepCase : BOOL
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
    Other : ARRAY[*] OF BYTE;
    Res : TSF_TestCase;
END_VAR
VAR_INPUT
    CaseNo : INT;
END_VAR
VAR
    C : TSF_VecStepCase;
    Definition : TSF_Definition;
    VecStep : TSF_VecStep;
    StepNo : INT;
    Result : WORD;
    Ok : BOOL;
    Bad : DINT;
END_VAR
C := TSF_TestVectors.Cases[CaseNo];
Definition.DevicePath := C.DevicePath;
Definition.Measurement := C.Measurement;
Definition.DataType := C.DataType;
Definition.TimeBlockSize := C.TimeBlockSize;
Definition.TimeAreaShare := C.TimeAreaShare;
Definition.MaxMessageSize := C.MaxMessageSize;
Ok := TRUE;
FOR StepNo := 1 TO C.StepCount DO
    VecStep := TSF_TestVectors.Steps[C.StepFirst + StepNo - 1];
    Result := TSF_TestDoStep(Writer, Block, Other, VecStep, Definition);
    Ok := TSF_TestCheckStep(Block, Writer, Res, StepNo, VecStep, Result) AND Ok;
    IF VecStep.Op = 3 AND C.GoldenLength > 0 AND Res.FirstBadByte < 0 THEN
        Bad := TSF_TestCompareGolden(Block, Writer, C.GoldenFirst, C.GoldenLength);
        IF Bad >= 0 THEN
            Res.FirstBadByte := Bad;
            Ok := FALSE;
        ELSE
            Ok := TSF_TestCopyCheck(Writer, Block, Res, StepNo) AND Ok;
        END_IF
    END_IF
END_FOR
Res.MsgLength := Writer.MsgLength;
Res.SampleCount := Writer.SampleCount;
Res.RejectedCount := Writer.RejectedCount;
Res.Passed := Ok;
Res.Ran := TRUE;
TSF_TestRunStepCase := Ok;
END_FUNCTION

(* Initialises the writer for recording case Rec (device root.plc.t1, measurement = case
   name, default sizes); returns the result of TSF_Init. *)
FUNCTION TSF_TestRecInit : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Rec : TSF_VecRecording;
END_VAR
VAR
    Definition : TSF_Definition;
END_VAR
Definition.DevicePath := 'root.plc.t1';
Definition.Measurement := Rec.Name;
Definition.DataType := Rec.DataType;
Definition.TimeBlockSize := 0;
Definition.TimeAreaShare := 0;
Definition.MaxMessageSize := 0;
TSF_TestRecInit := TSF_Init(Writer, Block, Definition);
END_FUNCTION

(* Appends up to Max samples of recording case Rec; returns TRUE (and G.Finished) when the
   case has all its samples: Count samples, or the first FULL rejection for Count = 0. *)
FUNCTION TSF_TestRecordSome : BOOL
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
    G : TSF_PatternState;
    Res : TSF_TestCase;
END_VAR
VAR_INPUT
    Rec : TSF_VecRecording;
    MaxCount : DINT;
END_VAR
VAR
    Num : DINT;
    Code : WORD;
END_VAR
FOR Num := 1 TO MaxCount DO
    IF Rec.Count > 0 AND G.K >= Rec.Count THEN
        G.Finished := TRUE;
    ELSIF G.K >= 2000000 THEN
        (* the block never got full: same safety limit as StPatterns *)
        TSF_TestExpect(Res, 0, 13, 0, DINT_TO_LWORD(G.K));
        G.Finished := TRUE;
    END_IF
    IF G.Finished THEN
        EXIT;
    END_IF
    TSF_PatternNext(G, Rec.Pattern, Rec.DataType);
    Code := TSF_TestAppend(Writer, Block, Rec.DataType, G.Stamp, G.Bits);
    G.K := G.K + 1;
    IF Code = TSF_E_REJECTED_FULL AND Rec.Count = 0 THEN
        G.Finished := TRUE;
        EXIT;
    END_IF
END_FOR
TSF_TestRecordSome := G.Finished;
END_FUNCTION

(* Window CRCs of a prepared recording, up to MaxBytes per call; compares each finished window
   with the vectors (Res.FirstBadWindow). Window = next window, CrcState = its CRC state (started by
   the caller for window 0). Returns TRUE when all windows are done. *)
FUNCTION TSF_TestWindowsSome : BOOL
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
    Res : TSF_TestCase;
    Window : DINT;
    CrcState : TSF_Crc32State;
END_VAR
VAR_INPUT
    Rec : TSF_VecRecording;
    MaxBytes : DINT;
END_VAR
VAR
    Budget : DINT;
    Before : DINT;
    Windows : DINT;
    WindowEnd : DINT;
END_VAR
Windows := (Writer.MsgLength + TSF_TestVectors.WINDOW - 1) / TSF_TestVectors.WINDOW;
Budget := MaxBytes;
WHILE Budget > 0 AND Window < Windows DO
    Before := CrcState.Pos;
    IF TSF_Crc32Run(Block, Writer, CrcState, Budget) THEN
        Budget := Budget - (CrcState.Pos - Before);
        IF Window >= Rec.WindowCount THEN
            (* more windows than expected: MsgLength differs as well *)
            IF Res.FirstBadWindow < 0 THEN
                Res.FirstBadWindow := Window;
            END_IF
        ELSIF CrcState.Result <> TSF_TestVectors.Windows[Rec.WindowFirst + DINT_TO_INT(Window)] THEN
            IF Res.FirstBadWindow < 0 THEN
                Res.FirstBadWindow := Window;
            END_IF
        END_IF
        Window := Window + 1;
        IF Window < Windows THEN
            WindowEnd := (Window + 1) * TSF_TestVectors.WINDOW;
            IF WindowEnd > Writer.MsgLength THEN
                WindowEnd := Writer.MsgLength;
            END_IF
            TSF_Crc32Start(CrcState, Window * TSF_TestVectors.WINDOW, WindowEnd);
        END_IF
    ELSE
        Budget := 0;
    END_IF
END_WHILE
TSF_TestWindowsSome := Window >= Windows;
END_FUNCTION

(* Final comparison of a recording case after its CRCs; returns R.Passed. *)
FUNCTION TSF_TestRecEvaluate : BOOL
VAR_IN_OUT
    Writer : TSF_Writer;
    Res : TSF_TestCase;
END_VAR
VAR_INPUT
    Rec : TSF_VecRecording;
    TotalCrc : DWORD;
END_VAR
TSF_TestExpect(Res, 0, 10, DINT_TO_LWORD(Rec.MsgLength), DINT_TO_LWORD(Writer.MsgLength));
TSF_TestExpect(Res, 0, 9, UDINT_TO_LWORD(Rec.SampleCount), UDINT_TO_LWORD(Writer.SampleCount));
TSF_TestExpect(Res, 0, 8, UDINT_TO_LWORD(Rec.RejectedCount), UDINT_TO_LWORD(Writer.RejectedCount));
TSF_TestExpect(Res, 0, 11, DWORD_TO_LWORD(Rec.Crc), DWORD_TO_LWORD(TotalCrc));
Res.MsgLength := Writer.MsgLength;
Res.SampleCount := Writer.SampleCount;
Res.RejectedCount := Writer.RejectedCount;
Res.Passed := Res.FirstBadStep < 0 AND Res.FirstBadWindow < 0;
Res.Ran := TRUE;
TSF_TestRecEvaluate := Res.Passed;
END_FUNCTION

(* Appends up to MaxCount timed noisy DOUBLE samples; returns TRUE at the first FULL rejection.
   Total = samples that fit (from the first pass, 0 = first pass: nothing is recorded). Each
   sample of the first and the last tenth keeps its shortest time in EmptyUs / FullUs (index
   1 = first sample of the tenth); Res.Peak... get the longest single measurement. *)
FUNCTION TSF_TestTimingSome : BOOL
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
    G : TSF_PatternState;
    Res : TSF_TestCase;
    EmptyUs : ARRAY[*] OF REAL;
    FullUs : ARRAY[*] OF REAL;
END_VAR
VAR_INPUT
    MaxCount : DINT;
    Total : DINT;
END_VAR
VAR
    Num : DINT;
    Before : LWORD;
    Us : LREAL;
    Code : WORD;
    U : TSF_LRealBits;
    Index : DINT;
END_VAR
FOR Num := 1 TO MaxCount DO
    IF G.K >= 2000000 THEN
        TSF_TestExpect(Res, 0, 13, 0, DINT_TO_LWORD(G.K));
        G.Finished := TRUE;
        EXIT;
    END_IF
    TSF_PatternNext(G, 5, TSF_DOUBLE);
    U.Bits := G.Bits;
    Before := TSF_TestNowNs();
    Code := TSF_AppendLReal(Writer, Block, G.Stamp, U.Value);
    Us := LWORD_TO_LREAL(TSF_TestNowNs() - Before) / 1000.0;
    G.K := G.K + 1;
    IF Code = TSF_E_REJECTED_FULL THEN
        G.Finished := TRUE;
        EXIT;
    ELSIF Code <> TSF_OK THEN
        TSF_TestExpect(Res, 0, 1, WORD_TO_LWORD(TSF_OK), WORD_TO_LWORD(Code));
        G.Finished := TRUE;
        EXIT;
    END_IF
    IF Total > 0 THEN
        IF G.K <= Total / 10 THEN
            Index := G.K;
            IF Us > Res.PeakAppendUsEmpty THEN
                Res.PeakAppendUsEmpty := Us;
            END_IF
            IF Index <= UPPER_BOUND(EmptyUs, 1) AND Us < REAL_TO_LREAL(EmptyUs[Index]) THEN
                EmptyUs[Index] := LREAL_TO_REAL(Us);
            END_IF
        ELSIF G.K > Total - Total / 10 THEN
            Index := G.K - (Total - Total / 10);
            IF Us > Res.PeakAppendUsFull THEN
                Res.PeakAppendUsFull := Us;
            END_IF
            IF Index <= UPPER_BOUND(FullUs, 1) AND Us < REAL_TO_LREAL(FullUs[Index]) THEN
                FullUs[Index] := LREAL_TO_REAL(Us);
            END_IF
        END_IF
    END_IF
END_FOR
TSF_TestTimingSome := G.Finished;
END_FUNCTION

(* Longest and average of the first Count per-sample times. *)
FUNCTION TSF_TestTimingStats : BOOL
VAR_IN_OUT
    Times : ARRAY[*] OF REAL;
END_VAR
VAR_INPUT
    Count : DINT;
END_VAR
VAR_OUTPUT
    MaxUs : LREAL;
    AvgUs : LREAL;
END_VAR
VAR
    I : DINT;
    Last : DINT;
    Sum : LREAL;
END_VAR
Last := Count;
IF Last > UPPER_BOUND(Times, 1) THEN
    Last := UPPER_BOUND(Times, 1);
END_IF
MaxUs := 0.0;
Sum := 0.0;
FOR I := 1 TO Last DO
    Sum := Sum + REAL_TO_LREAL(Times[I]);
    IF REAL_TO_LREAL(Times[I]) > MaxUs THEN
        MaxUs := REAL_TO_LREAL(Times[I]);
    END_IF
END_FOR
IF Last > 0 THEN
    AvgUs := Sum / DINT_TO_LREAL(Last);
ELSE
    AvgUs := 0.0;
END_IF
TSF_TestTimingStats := TRUE;
END_FUNCTION

PROGRAM TSF_TestMain
VAR_INPUT
    (* rising edge: run all cases *)
    Start : BOOL;
    (* step case / recording case whose message is written to tsf_<name>.tsfile, 0 = none *)
    DumpCase : INT;
    DumpRecording : INT;
    (* work per cycle of the recording and timing cases; small enough for a PFC200 next to
       production tasks of the same priority *)
    MaxSamplesPerCycle : DINT := 100;
    MaxCrcBytesPerCycle : DINT := 512;
END_VAR
VAR_OUTPUT
    Summary : TSF_TestSummary;
    Results : ARRAY[1..TSF_TestVectors.CASE_COUNT] OF TSF_TestCase;
    RecResults : ARRAY[1..TSF_TestVectors.REC_COUNT] OF TSF_TestCase;
    Timing : TSF_TestCase;
    (* memory of one writer instance in bytes *)
    WriterSize : DINT;
    DumpDone : BOOL;
    DumpError : BOOL;
END_VAR
VAR
    StartTrig : R_TRIG;
    (* 0 idle, 1 step case, 2 dump, 3 finished, 4 recording start, 5 recording, 6 window CRCs,
       7 total CRC, 8 timing start, 9 timing *)
    TimingPass : INT;
    TimingTotal : DINT;
    (* shortest time per sample of the first / last tenth over the timed runs *)
    TimingEmptyUs : ARRAY[1..1000] OF REAL;
    TimingFullUs : ARRAY[1..1000] OF REAL;
    Phase : INT;
    (* phase after the dump *)
    NextPhase : INT;
    CaseNo : INT;
    RecNo : INT;
    Writer : TSF_Writer;
    EmptyWriter : TSF_Writer;
    EmptyResult : TSF_TestCase;
    Block4k : ARRAY[0..4095] OF BYTE;
    Block16k : ARRAY[0..16383] OF BYTE;
    BlockSmall : ARRAY[0..99] OF BYTE;
    Other : ARRAY[0..63] OF BYTE;
    BlockSize : DINT;
    I : DINT;
    Rec : TSF_VecRecording;
    Gen : TSF_PatternState;
    Code : WORD;
    Window : DINT;
    WindowEnd : DINT;
    Crc : TSF_Crc32State;
    Finished : BOOL;
    TimingDefinition : TSF_Definition;
    (* dump of one message to a file (TSF_TestSys.st, platform specific) *)
    Dump : TSF_TestDump;
    DumpName : STRING(63);
    DumpBuffer : ARRAY[1..3] OF POINTER TO BYTE;
    DumpLength : ARRAY[1..3] OF DINT;
END_VAR
VAR CONSTANT
    (* timed runs of the timing case (after the counting run) *)
    TIMING_RUNS : INT := 5;
END_VAR

StartTrig(CLK := Start);
IF StartTrig.Q THEN
    Summary.Finished := FALSE;
    Summary.Passed := 0;
    Summary.Failed := 0;
    DumpDone := FALSE;
    DumpError := FALSE;
    FOR CaseNo := 1 TO TSF_TestVectors.CASE_COUNT DO
        Results[CaseNo] := EmptyResult;
        Results[CaseNo].Name := TSF_TestVectors.Cases[CaseNo].Name;
        Results[CaseNo].FirstBadStep := -1;
        Results[CaseNo].FirstBadWindow := -1;
        Results[CaseNo].FirstBadByte := -1;
    END_FOR
    FOR RecNo := 1 TO TSF_TestVectors.REC_COUNT DO
        RecResults[RecNo] := EmptyResult;
        RecResults[RecNo].Name := TSF_TestVectors.Rec[RecNo].Name;
        RecResults[RecNo].FirstBadStep := -1;
        RecResults[RecNo].FirstBadWindow := -1;
        RecResults[RecNo].FirstBadByte := -1;
    END_FOR
    Timing := EmptyResult;
    Timing.Name := 'timing_double';
    Timing.FirstBadStep := -1;
    Timing.FirstBadWindow := -1;
    Timing.FirstBadByte := -1;
    WriterSize := SIZEOF(Writer);
    TimingPass := 0;
    CaseNo := 1;
    RecNo := 1;
    Phase := 1;
END_IF

CASE Phase OF
    1: (* one step case per cycle *)
        Writer := EmptyWriter;
        BlockSize := TSF_TestVectors.Cases[CaseNo].BlockSize;
        (* fill the blocks with a pattern: a byte the writer forgets to write shows up *)
        FOR I := 0 TO 4095 DO
            Block4k[I] := 16#A5;
        END_FOR
        FOR I := 0 TO 99 DO
            BlockSmall[I] := 16#A5;
        END_FOR
        IF BlockSize = 4096 THEN
            TSF_TestRunStepCase(Writer, Block4k, Other, Results[CaseNo], CaseNo);
        ELSIF BlockSize = 100 THEN
            TSF_TestRunStepCase(Writer, BlockSmall, Other, Results[CaseNo], CaseNo);
        ELSE
            Results[CaseNo].Ran := TRUE;
            Results[CaseNo].Passed := FALSE;
            Results[CaseNo].BadField := 12;
            Results[CaseNo].Got := DINT_TO_LWORD(BlockSize);
        END_IF
        IF Results[CaseNo].Passed THEN
            Summary.Passed := Summary.Passed + 1;
        ELSE
            Summary.Failed := Summary.Failed + 1;
        END_IF
        (* next: the following step case, then the recording cases *)
        IF CaseNo < TSF_TestVectors.CASE_COUNT THEN
            NextPhase := 1;
        ELSE
            NextPhase := 4;
        END_IF
        IF CaseNo = DumpCase AND (Writer.State = TSF_PREPARED OR Writer.State = TSF_LOCKED) THEN
            DumpName := TSF_TestVectors.Cases[CaseNo].Name;
            Phase := 2;
        ELSE
            Phase := NextPhase;
        END_IF
        CaseNo := CaseNo + 1;

    2: (* write the message (three segments) to tsf_<name>.tsfile *)
        IF NOT Dump.Busy AND NOT Dump.Done AND NOT Dump.Error THEN
            FOR I := 1 TO 3 DO
                IF BlockSize = 4096 THEN
                    DumpBuffer[I] := ADR(Block4k[Writer.SegStart[I]]);
                ELSIF BlockSize = 16384 THEN
                    DumpBuffer[I] := ADR(Block16k[Writer.SegStart[I]]);
                ELSE
                    DumpBuffer[I] := ADR(BlockSmall[Writer.SegStart[I]]);
                END_IF
                DumpLength[I] := Writer.SegLength[I];
            END_FOR
            Dump(Start := TRUE, Reset := FALSE, FileName := CONCAT('tsf_', CONCAT(DumpName, '.tsfile')),
                Buffer := DumpBuffer, Length := DumpLength);
        ELSE
            Dump(Start := FALSE, Reset := FALSE);
        END_IF
        IF NOT Dump.Busy THEN
            DumpDone := Dump.Done;
            DumpError := Dump.Error;
            Dump(Start := FALSE, Reset := TRUE);
            Phase := NextPhase;
        END_IF

    3:
        Summary.Finished := TRUE;
        Phase := 0;

    4: (* recording case: init, generator *)
        Rec := TSF_TestVectors.Rec[RecNo];
        BlockSize := Rec.BlockSize;
        Writer := EmptyWriter;
        IF BlockSize = 4096 THEN
            FOR I := 0 TO 4095 DO
                Block4k[I] := 16#A5;
            END_FOR
            Code := TSF_TestRecInit(Writer, Block4k, Rec);
        ELSE
            FOR I := 0 TO 16383 DO
                Block16k[I] := 16#A5;
            END_FOR
            Code := TSF_TestRecInit(Writer, Block16k, Rec);
        END_IF
        TSF_PatternStart(Gen, Rec.Seed);
        IF BlockSize <> 4096 AND BlockSize <> 16384 THEN
            RecResults[RecNo].BadField := 12;
            RecResults[RecNo].FirstBadStep := 0;
            RecResults[RecNo].Got := DINT_TO_LWORD(BlockSize);
            Phase := 7;
        ELSIF TSF_TestExpect(RecResults[RecNo], 0, 1, WORD_TO_LWORD(TSF_OK), WORD_TO_LWORD(Code)) THEN
            Phase := 5;
        ELSE
            Phase := 7;
        END_IF
        TSF_Crc32Start(Crc, 0, 0);

    5: (* samples, MaxSamplesPerCycle per cycle; then prepare *)
        IF BlockSize = 4096 THEN
            Finished := TSF_TestRecordSome(Writer, Block4k, Gen, RecResults[RecNo], Rec, MaxSamplesPerCycle);
        ELSE
            Finished := TSF_TestRecordSome(Writer, Block16k, Gen, RecResults[RecNo], Rec, MaxSamplesPerCycle);
        END_IF
        IF Finished THEN
            IF BlockSize = 4096 THEN
                Code := TSF_Prepare(Writer, Block4k);
            ELSE
                Code := TSF_Prepare(Writer, Block16k);
            END_IF
            IF TSF_TestExpect(RecResults[RecNo], 0, 1, WORD_TO_LWORD(TSF_OK), WORD_TO_LWORD(Code)) THEN
                Window := 0;
                WindowEnd := TSF_TestVectors.WINDOW;
                IF WindowEnd > Writer.MsgLength THEN
                    WindowEnd := Writer.MsgLength;
                END_IF
                TSF_Crc32Start(Crc, 0, WindowEnd);
                Phase := 6;
            ELSE
                Phase := 7;
            END_IF
        END_IF

    6: (* window CRCs *)
        IF BlockSize = 4096 THEN
            Finished := TSF_TestWindowsSome(Writer, Block4k, RecResults[RecNo], Window, Crc, Rec, MaxCrcBytesPerCycle);
        ELSE
            Finished := TSF_TestWindowsSome(Writer, Block16k, RecResults[RecNo], Window, Crc, Rec, MaxCrcBytesPerCycle);
        END_IF
        IF Finished THEN
            TSF_Crc32Start(Crc, 0, Writer.MsgLength);
            Phase := 7;
        END_IF

    7: (* CRC of the whole message, then the comparison *)
        IF BlockSize = 4096 THEN
            Finished := TSF_Crc32Run(Block4k, Writer, Crc, MaxCrcBytesPerCycle);
        ELSIF BlockSize = 16384 THEN
            Finished := TSF_Crc32Run(Block16k, Writer, Crc, MaxCrcBytesPerCycle);
        ELSE
            Finished := TRUE;
        END_IF
        IF Finished THEN
            IF TSF_TestRecEvaluate(Writer, RecResults[RecNo], Rec, Crc.Result) THEN
                Summary.Passed := Summary.Passed + 1;
            ELSE
                Summary.Failed := Summary.Failed + 1;
            END_IF
            IF RecNo < TSF_TestVectors.REC_COUNT THEN
                NextPhase := 4;
            ELSE
                NextPhase := 8;
            END_IF
            IF RecNo = DumpRecording AND (Writer.State = TSF_PREPARED OR Writer.State = TSF_LOCKED) THEN
                DumpName := Rec.Name;
                Phase := 2;
            ELSE
                Phase := NextPhase;
            END_IF
            RecNo := RecNo + 1;
        END_IF

    8: (* timing case: DOUBLE, noisy, 16 KB, time block size 32; pass 1 counts, pass 2 times *)
        IF TimingPass = 0 THEN
            (* run 1 counts the samples that fit *)
            TimingPass := 1;
            TimingTotal := 0;
        ELSE
            IF TimingPass = 1 THEN
                TimingTotal := Gen.K - 1;
                FOR I := 1 TO 1000 DO
                    TimingEmptyUs[I] := 1.0E9;
                    TimingFullUs[I] := 1.0E9;
                END_FOR
            END_IF
            TimingPass := TimingPass + 1;
        END_IF
        Writer := EmptyWriter;
        TimingDefinition.DevicePath := 'root.plc.t1';
        TimingDefinition.Measurement := 'timing_double';
        TimingDefinition.DataType := TSF_DOUBLE;
        TimingDefinition.TimeBlockSize := 0;   (* automatic: 128 on the 16 KB block *)
        TimingDefinition.TimeAreaShare := 0;
        TimingDefinition.MaxMessageSize := 0;
        Code := TSF_Init(Writer, Block16k, TimingDefinition);
        TSF_PatternStart(Gen, 16#2545F491);
        IF TSF_TestExpect(Timing, 0, 1, WORD_TO_LWORD(TSF_OK), WORD_TO_LWORD(Code)) THEN
            Phase := 9;
        ELSE
            TimingPass := 0;
            Timing.Ran := TRUE;
            Phase := 3;
        END_IF

    9:
        IF NOT TSF_TestTimingSome(Writer, Block16k, Gen, Timing, TimingEmptyUs, TimingFullUs,
            MaxSamplesPerCycle, TimingTotal) THEN
            ;
        ELSIF TimingPass <= TIMING_RUNS AND Timing.FirstBadStep < 0 THEN
            Phase := 8;
        ELSE
            TimingPass := 0;
            TSF_TestTimingStats(Times := TimingEmptyUs, Count := TimingTotal / 10,
                MaxUs => Timing.MaxAppendUsEmpty, AvgUs => Timing.AvgAppendUsEmpty);
            TSF_TestTimingStats(Times := TimingFullUs, Count := TimingTotal / 10,
                MaxUs => Timing.MaxAppendUsFull, AvgUs => Timing.AvgAppendUsFull);
            Timing.SampleCount := Writer.SampleCount;
            Timing.RejectedCount := Writer.RejectedCount;
            Timing.Passed := Timing.FirstBadStep < 0 AND Timing.MaxAppendUsEmpty > 0.0
                AND Timing.MaxAppendUsFull <= 2.0 * Timing.MaxAppendUsEmpty;
            Timing.Ran := TRUE;
            Phase := 3;
        END_IF
END_CASE
END_PROGRAM
