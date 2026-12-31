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
(* TsFile PLC writer: the aligned writer (port of the Java AlignedBlock and AlignedSizing).
   One TSF_AlignedWriter per device, used with the same memory block on every call. A row is
   staged with TSF_AlignedSet... (one call per present value) and recorded with
   TSF_AlignedAppendRow; columns not set in a row are missing (null) at that timestamp.

   | file start + time chunk header | time area | head 1 | bitmap 1 | values 1 | ... | file end reserve | *)

(* Records an error in the status and returns it. *)
FUNCTION TSF_AFail : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
END_VAR
VAR_INPUT
    Code : WORD;
END_VAR
Writer.Error := TRUE;
Writer.ErrorID := Code;
TSF_AFail := Code;
END_FUNCTION

(* Checks done by every function but TSF_AlignedInit. *)
FUNCTION TSF_ACommon : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
END_VAR
IF Writer.State = TSF_UNINITIALISED THEN
    TSF_ACommon := TSF_AFail(Writer, TSF_E_NOT_INITIALISED);
ELSIF TSF_BlockLength(Block) <> Writer.BlockLength THEN
    TSF_ACommon := TSF_AFail(Writer, TSF_E_BLOCK_CHANGED);
ELSE
    TSF_ACommon := TSF_OK;
END_IF
END_FUNCTION

FUNCTION TSF_ASetState : BOOL
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
END_VAR
VAR_INPUT
    State : USINT;
END_VAR
Writer.State := State;
Writer.Busy := State = TSF_PREPARED OR State = TSF_LOCKED;
TSF_ASetState := TRUE;
END_FUNCTION

(* Default weight of a value area. *)
FUNCTION TSF_ADefaultWeight : USINT
VAR_INPUT
    DataType : USINT;
END_VAR
CASE DataType OF
    0: TSF_ADefaultWeight := TSF_WEIGHT_BOOLEAN;
    1: TSF_ADefaultWeight := TSF_WEIGHT_INT32;
    2: TSF_ADefaultWeight := TSF_WEIGHT_INT64;
    3: TSF_ADefaultWeight := TSF_WEIGHT_FLOAT;
ELSE
    TSF_ADefaultWeight := TSF_WEIGHT_DOUBLE;
END_CASE
END_FUNCTION

(* Automatic TS_2DIFF block size of a stream: the largest of 128, 64, 32, 16 and 8 whose open block
   (BlockSize raw values of RawBytes each) takes at most half of the stream's area; 8 below. *)
FUNCTION TSF_ABlockSizeFor : USINT
VAR_INPUT
    AreaBytes : DINT;
    RawBytes : DINT;
END_VAR
VAR
    Size : DINT;
END_VAR
Size := 128;
WHILE Size > 8 AND 2 * Size * RawBytes > AreaBytes DO
    Size := Size / 2;
END_WHILE
TSF_ABlockSizeFor := DINT_TO_USINT(Size);
END_FUNCTION

(* A > B in unsigned byte order (names are ASCII). *)
FUNCTION TSF_ANameGreater : BOOL
VAR_INPUT
    A : STRING(63);
    B : STRING(63);
END_VAR
VAR
    I : INT;
    La : INT;
    Lb : INT;
END_VAR
La := LEN(A);
Lb := LEN(B);
FOR I := 0 TO MIN(La, Lb) - 1 DO
    IF A[I] <> B[I] THEN
        TSF_ANameGreater := A[I] > B[I];
        RETURN;
    END_IF
END_FOR
TSF_ANameGreater := La > Lb;
END_FUNCTION

(* Bytes of the file end entry of one column (with the reserved 4-byte row count). *)
FUNCTION TSF_AEntrySize : DINT
VAR_INPUT
    NameChars : DINT;
    DataType : USINT;
END_VAR
TSF_AEntrySize := 1 + 1 + NameChars + 1 + 1 + 4 + 16 + TSF_StatsValueBytes(DataType) + 8;
END_FUNCTION

(* End of the used part of column C's value area. *)
FUNCTION TSF_AValueUsed : DINT
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
END_VAR
VAR_INPUT
    C : USINT;
END_VAR
CASE Writer.Col[C].DataType OF
    0: TSF_AValueUsed := TSF_RUsed(Writer.Col[C].BoolStream);
    1, 2: TSF_AValueUsed := TSF_T2Used(Writer.Col[C].IntStream);
ELSE
    TSF_AValueUsed := TSF_GUsed(Writer.Col[C].FloatStream);
END_CASE
END_FUNCTION

(* Used share in percent. *)
FUNCTION TSF_APercent : USINT
VAR_INPUT
    Used : DINT;
    Size : DINT;
END_VAR
IF Size <= 0 THEN
    TSF_APercent := 100;
ELSE
    TSF_APercent := LINT_TO_USINT(DINT_TO_LINT(Used) * 100 / DINT_TO_LINT(Size));
END_IF
END_FUNCTION

(* FillLevel: the largest used share of the time area, a value area or the row limit. *)
FUNCTION TSF_AUpdateStatus : BOOL
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
END_VAR
VAR
    Fill : USINT;
    Share : USINT;
    C : USINT;
END_VAR
Fill := TSF_APercent(TSF_T2Used(Writer.TimeStream) - Writer.HeaderEnd, Writer.TimeLimit - Writer.HeaderEnd);
Share := TSF_APercent(UDINT_TO_DINT(Writer.SampleCount), Writer.MaxRows);
IF Share > Fill THEN
    Fill := Share;
END_IF
FOR C := 1 TO Writer.ColumnCount DO
    Share := TSF_APercent(TSF_AValueUsed(Writer, C) - Writer.Col[C].ValueStart,
        Writer.Col[C].ValueLimit - Writer.Col[C].ValueStart);
    IF Share > Fill THEN
        Fill := Share;
    END_IF
END_FOR
Writer.FillLevel := Fill;
TSF_AUpdateStatus := TRUE;
END_FUNCTION

(* Empties the streams, statistics and staged row (after init and after a release). *)
FUNCTION TSF_AResetData : BOOL
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR
    C : USINT;
    I : INT;
END_VAR
TSF_T2Reset(Writer.TimeStream);
FOR C := 1 TO Writer.ColumnCount DO
    CASE Writer.Col[C].DataType OF
        0: TSF_RReset(Block, Writer.Col[C].BoolStream);
        1, 2: TSF_T2Reset(Writer.Col[C].IntStream);
    ELSE
        TSF_GReset(Writer.Col[C].FloatStream);
    END_CASE
    TSF_StatsReset(Writer.Col[C].Stats);
    Writer.Col[C].Staged := FALSE;
    Writer.Col[C].StagedBits := 0;
    Writer.Col[C].ChunkOffset := 0;
END_FOR
FOR I := 1 TO 2 * TSF_MAX_COLUMNS + 2 DO
    Writer.SegStart[I] := 0;
    Writer.SegLength[I] := 0;
END_FOR
Writer.SegCount := 0;
Writer.MsgLength := 0;
Writer.SampleCount := 0;
Writer.Full := FALSE;
Writer.FirstTimestamp := 0;
Writer.LastTimestamp := 0;
TSF_AUpdateStatus(Writer);
TSF_AResetData := TRUE;
END_FUNCTION

(* Checks the definition and the block, writes the file start and the column heads and prepares
   the areas. Allowed in any state but locked, and starts over; a locked writer is refused with
   TSF_E_LOCKED and nothing changes (release or unlock it first). Check order: locked, column
   count, time block size, MaxRows, maximum message size, device path, then per column data type,
   name and duplicate name; then block too large, block (or MaxRows) too small. *)
FUNCTION TSF_AlignedInit : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
    Definition : TSF_AlignedDefinition;
END_VAR
VAR
    Empty : TSF_AlignedWriter;
    Code : WORD;
    Cols : USINT;
    C : USINT;
    J : USINT;
    K : INT;
    Size : DINT;
    DeviceIdSize : DINT;
    FileStart : DINT;
    TailReserve : DINT;
    Fixed : DINT;
    Space : DINT;
    MaxRows : LINT;
    BitmapBytes : LINT;
    DataSpace : LINT;
    TimeWeight : LINT;
    Weight : ARRAY[1..TSF_MAX_COLUMNS] OF LINT;
    Total : LINT;
    TimeArea : DINT;
    Area : ARRAY[1..TSF_MAX_COLUMNS] OF DINT;
    Rest : DINT;
    Fits : BOOL;
    Pos : DINT;
    BlockSize : USINT;
    Raw : DINT;
END_VAR
IF Writer.State = TSF_LOCKED THEN
    TSF_AlignedInit := TSF_E_LOCKED;
    RETURN;
END_IF
Writer := Empty;
Code := TSF_OK;
Cols := Definition.ColumnCount;
IF Cols = 0 OR Cols > TSF_MAX_COLUMNS THEN
    Code := TSF_E_BAD_COLUMN_COUNT;
ELSIF Definition.TimeBlockSize > TSF_MAX_TIME_BLOCK_SIZE THEN
    Code := TSF_E_BAD_TIME_BLOCK_SIZE;
ELSIF Definition.MaxRows < 0 THEN
    Code := TSF_E_BAD_MAX_ROWS;
ELSIF Definition.MaxMessageSize < 0 THEN
    Code := TSF_E_BAD_MAX_MESSAGE_SIZE;
ELSE
    Code := TSF_CheckDevicePath(Definition.DevicePath);
    C := 1;
    WHILE Code = TSF_OK AND C <= Cols DO
        IF Definition.DataType[C] > TSF_DOUBLE THEN
            Code := TSF_E_BAD_DATA_TYPE;
        ELSE
            Code := TSF_CheckMeasurement(Definition.Name[C]);
        END_IF
        J := 1;
        WHILE Code = TSF_OK AND J < C DO
            IF Definition.Name[J] = Definition.Name[C] THEN
                Code := TSF_E_DUPLICATE_MEASUREMENT;
            END_IF
            J := J + 1;
        END_WHILE
        C := C + 1;
    END_WHILE
END_IF
IF Code = TSF_OK THEN
    Size := TSF_BlockLength(Block);
    IF Definition.MaxMessageSize > 0 AND Definition.MaxMessageSize < Size THEN
        Size := Definition.MaxMessageSize;
    END_IF
    DeviceIdSize := LEN(Definition.DevicePath) + 2;
    FileStart := 6 + 1 + 1 + DeviceIdSize + 14;
    TailReserve := 1 + 32                                   (* separator, time column entry *)
        + (1 + 1 + 8 + 8 + 1)                               (* index node *)
        + (1 + 1 + TSF_TableNameLen(Definition.DevicePath) + 1 + DeviceIdSize + 8 + 8 + 1)
        + 1 + 8 + 4 + 6;                                    (* schemas, metaOffset, size, magic *)
    Fixed := FileStart;
    FOR C := 1 TO Cols DO
        TailReserve := TailReserve + TSF_AEntrySize(LEN(Definition.Name[C]), Definition.DataType[C]);
        Fixed := Fixed + 18 + LEN(Definition.Name[C]);     (* column head *)
    END_FOR
    Fixed := Fixed + TailReserve;
    Space := Size - Fixed;
    IF Definition.MaxRows > 0 THEN
        MaxRows := DINT_TO_LINT(Definition.MaxRows);
    ELSIF Space > 0 THEN
        MaxRows := 8 * DINT_TO_LINT(Space) / (2 + 5 * USINT_TO_LINT(Cols));
    ELSE
        MaxRows := 0;
    END_IF
    BitmapBytes := (MaxRows + 7) / 8;
    DataSpace := DINT_TO_LINT(Space) - USINT_TO_LINT(Cols) * BitmapBytes;
    IF Definition.TimeWeight = 0 THEN
        TimeWeight := TSF_DEFAULT_TIME_WEIGHT;
    ELSE
        TimeWeight := Definition.TimeWeight;
    END_IF
    Total := TimeWeight;
    FOR C := 1 TO Cols DO
        IF Definition.Weight[C] = 0 THEN
            Weight[C] := TSF_ADefaultWeight(Definition.DataType[C]);
        ELSE
            Weight[C] := Definition.Weight[C];
        END_IF
        Total := Total + Weight[C];
    END_FOR
    IF DataSpace > TSF_MAX_DATA_SPACE THEN
        Code := TSF_E_BLOCK_TOO_LARGE;
    ELSE
        Fits := MaxRows > 0 AND DataSpace > 0;
        IF Fits THEN
            TimeArea := LINT_TO_DINT(DataSpace * TimeWeight / Total);
            Rest := LINT_TO_DINT(DataSpace) - TimeArea;
            FOR C := 1 TO Cols - 1 DO
                Area[C] := LINT_TO_DINT(DataSpace * Weight[C] / Total);
                Rest := Rest - Area[C];
            END_FOR
            Area[Cols] := Rest;
            Fits := TimeArea >= 24;
            FOR C := 1 TO Cols DO
                Fits := Fits AND Area[C] >= TSF_MinValueArea(Definition.DataType[C]);
            END_FOR
        END_IF
        IF NOT Fits THEN
            IF Definition.MaxRows > 0 THEN
                Code := TSF_E_BAD_MAX_ROWS;
            ELSE
                Code := TSF_E_BLOCK_TOO_SMALL;
            END_IF
        END_IF
    END_IF
END_IF
IF Code <> TSF_OK THEN
    TSF_AlignedInit := TSF_AFail(Writer, Code);
    RETURN;
END_IF

Writer.BlockLength := TSF_BlockLength(Block);
Writer.ColumnCount := Cols;
Writer.MaxRows := LINT_TO_DINT(MaxRows);
Writer.HeaderEnd := TSF_AWriteFileStart(Block, Writer, Definition);
Writer.TimeLimit := Writer.HeaderEnd + TimeArea;
IF Definition.TimeBlockSize > 0 THEN
    BlockSize := Definition.TimeBlockSize;
ELSE
    BlockSize := TSF_ABlockSizeFor(TimeArea, 8);
END_IF
TSF_T2Init(Writer.TimeStream, Writer.HeaderEnd, Writer.TimeLimit, BlockSize, FALSE);
Pos := Writer.TimeLimit;
FOR C := 1 TO Cols DO
    Writer.Col[C].DataType := Definition.DataType[C];
    Writer.Col[C].HeadStart := Pos;
    Writer.Col[C].BitmapStart := TSF_AWriteHead(Block, Writer, C, Definition.Name[C]);
    Writer.Col[C].ValueStart := Writer.Col[C].BitmapStart + LINT_TO_DINT(BitmapBytes);
    Writer.Col[C].ValueLimit := Writer.Col[C].ValueStart + Area[C];
    Pos := Writer.Col[C].ValueLimit;
    CASE Writer.Col[C].DataType OF
        0: TSF_RInit(Block, Writer.Col[C].BoolStream, Writer.Col[C].ValueStart, Writer.Col[C].ValueLimit);
        1, 2:
            IF Writer.Col[C].DataType = TSF_INT32 THEN
                Raw := 4;
            ELSE
                Raw := 8;
            END_IF
            IF Definition.TimeBlockSize > 0 THEN
                BlockSize := Definition.TimeBlockSize;
            ELSE
                BlockSize := TSF_ABlockSizeFor(Area[C], Raw);
            END_IF
            TSF_T2Init(Writer.Col[C].IntStream, Writer.Col[C].ValueStart, Writer.Col[C].ValueLimit,
                BlockSize, Writer.Col[C].DataType = TSF_INT32);
        3: TSF_GInit(Writer.Col[C].FloatStream, Writer.Col[C].ValueStart, Writer.Col[C].ValueLimit, FALSE);
    ELSE
        TSF_GInit(Writer.Col[C].FloatStream, Writer.Col[C].ValueStart, Writer.Col[C].ValueLimit, TRUE);
    END_CASE
END_FOR
Writer.TailStart := Pos;
(* name order: insertion sort, as the Java model *)
FOR C := 1 TO Cols DO
    K := USINT_TO_INT(C) - 1;
    WHILE K >= 1 AND_THEN TSF_ANameGreater(Definition.Name[Writer.NameOrder[K]], Definition.Name[C]) DO
        Writer.NameOrder[K + 1] := Writer.NameOrder[K];
        K := K - 1;
    END_WHILE
    Writer.NameOrder[K + 1] := C;
END_FOR
TSF_AResetData(Writer, Block);
TSF_ASetState(Writer, TSF_RECORDING);
TSF_AlignedInit := TSF_OK;
END_FUNCTION

(* Stages one value for the next row (checks: busy, column, type). Setting a column twice keeps the
   last value. A refusal changes nothing and returns its code only. *)
FUNCTION TSF_AStage : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Column : USINT;
    ValueType : USINT;
    Bits : LWORD;
END_VAR
VAR
    Code : WORD;
END_VAR
Code := TSF_ACommon(Writer, Block);
IF Code <> TSF_OK THEN
    TSF_AStage := Code;
    RETURN;
END_IF
IF Writer.State <> TSF_RECORDING THEN
    TSF_AStage := TSF_E_REJECTED_BUSY;
ELSIF Column < 1 OR Column > Writer.ColumnCount THEN
    TSF_AStage := TSF_E_BAD_COLUMN;
ELSIF Writer.Col[Column].DataType <> ValueType THEN
    TSF_AStage := TSF_E_REJECTED_TYPE;
ELSE
    Writer.Col[Column].Staged := TRUE;
    Writer.Col[Column].StagedBits := Bits;
    TSF_AStage := TSF_OK;
END_IF
END_FUNCTION

FUNCTION TSF_AlignedSetBool : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Column : USINT;
    Value : BOOL;
END_VAR
TSF_AlignedSetBool := TSF_AStage(Writer, Block, Column, TSF_BOOLEAN, BOOL_TO_LWORD(Value));
END_FUNCTION

FUNCTION TSF_AlignedSetDInt : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Column : USINT;
    Value : DINT;
END_VAR
TSF_AlignedSetDInt := TSF_AStage(Writer, Block, Column, TSF_INT32, LINT_TO_LWORD(DINT_TO_LINT(Value)));
END_FUNCTION

FUNCTION TSF_AlignedSetLInt : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Column : USINT;
    Value : LINT;
END_VAR
TSF_AlignedSetLInt := TSF_AStage(Writer, Block, Column, TSF_INT64, LINT_TO_LWORD(Value));
END_FUNCTION

(* Stages a FLOAT; its bits are kept exactly. *)
FUNCTION TSF_AlignedSetReal : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Column : USINT;
    Value : REAL;
END_VAR
VAR
    U : TSF_RealBits;
END_VAR
U.Value := Value;
TSF_AlignedSetReal := TSF_AStage(Writer, Block, Column, TSF_FLOAT, DWORD_TO_LWORD(U.Bits));
END_FUNCTION

(* Stages a DOUBLE; its bits are kept exactly. *)
FUNCTION TSF_AlignedSetLReal : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Column : USINT;
    Value : LREAL;
END_VAR
VAR
    U : TSF_LRealBits;
END_VAR
U.Value := Value;
TSF_AlignedSetLReal := TSF_AStage(Writer, Block, Column, TSF_DOUBLE, U.Bits);
END_FUNCTION

(* Stages a value given as raw bits (BOOLEAN 0/1, INT32/INT64 the value, FLOAT/DOUBLE the IEEE
   bits); for test programs that replay recorded rows. *)
FUNCTION TSF_AlignedSetBits : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Column : USINT;
    ValueType : USINT;
    Bits : LWORD;
END_VAR
VAR
    V : LWORD;
END_VAR
V := Bits;
IF ValueType = TSF_INT32 THEN
    V := LINT_TO_LWORD(DINT_TO_LINT(DWORD_TO_DINT(LWORD_TO_DWORD(Bits))));
ELSIF ValueType = TSF_FLOAT THEN
    V := Bits AND 16#00000000FFFFFFFF;
ELSIF ValueType = TSF_BOOLEAN THEN
    V := BOOL_TO_LWORD(Bits <> 0);
END_IF
TSF_AlignedSetBits := TSF_AStage(Writer, Block, Column, ValueType, V);
END_FUNCTION

(* Column C's stream has room for its staged value. *)
FUNCTION TSF_AValueFits : BOOL
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
END_VAR
VAR_INPUT
    C : USINT;
END_VAR
CASE Writer.Col[C].DataType OF
    0: TSF_AValueFits := TSF_RFits(Writer.Col[C].BoolStream);
    1, 2: TSF_AValueFits := TSF_T2Fits(Writer.Col[C].IntStream);
ELSE
    TSF_AValueFits := TSF_GFits(Writer.Col[C].FloatStream, Writer.Col[C].StagedBits);
END_CASE
END_FUNCTION

(* Appends column C's staged value to its stream and statistics. *)
FUNCTION TSF_AAppendValue : BOOL
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    C : USINT;
    Timestamp : LINT;
END_VAR
VAR
    Bits : LWORD;
    Rb : TSF_RealBits;
    Db : TSF_LRealBits;
END_VAR
Bits := Writer.Col[C].StagedBits;
CASE Writer.Col[C].DataType OF
    0:
        TSF_RAppend(Block, Writer.Col[C].BoolStream, Bits <> 0);
        TSF_StatsBool(Writer.Col[C].Stats, Timestamp, Bits <> 0);
    1:
        TSF_T2Append(Block, Writer.Col[C].IntStream, LWORD_TO_LINT(Bits));
        TSF_StatsLong(Writer.Col[C].Stats, Timestamp, LWORD_TO_LINT(Bits), FALSE);
    2:
        TSF_T2Append(Block, Writer.Col[C].IntStream, LWORD_TO_LINT(Bits));
        TSF_StatsLong(Writer.Col[C].Stats, Timestamp, LWORD_TO_LINT(Bits), TRUE);
    3:
        TSF_GAppend(Block, Writer.Col[C].FloatStream, Bits);
        Rb.Bits := LWORD_TO_DWORD(Bits);
        TSF_StatsDouble(Writer.Col[C].Stats, Timestamp, REAL_TO_LREAL(Rb.Value));
ELSE
    TSF_GAppend(Block, Writer.Col[C].FloatStream, Bits);
    Db.Bits := Bits;
    TSF_StatsDouble(Writer.Col[C].Stats, Timestamp, Db.Value);
END_CASE
TSF_AAppendValue := TRUE;
END_FUNCTION

(* Records the staged row at Timestamp, or rejects it whole (checks: busy, empty row, time
   order, full); clears the staged row either way. A rejection counts in RejectedCount (a
   time-order rejection also in TimeOrderCount) and is returned only (Error/ErrorID are not set). *)
FUNCTION TSF_AlignedAppendRow : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Timestamp : LINT;
END_VAR
VAR
    Code : WORD;
    C : USINT;
    AnySet : BOOL;
    Fits : BOOL;
    Rows : DINT;
    BitNo : DINT;
    Pos : DINT;
    B : BYTE;
END_VAR
Code := TSF_ACommon(Writer, Block);
IF Code <> TSF_OK THEN
    (* cleared on this refusal too (ColumnCount is 0 if never initialised) *)
    FOR C := 1 TO Writer.ColumnCount DO
        Writer.Col[C].Staged := FALSE;
    END_FOR
    TSF_AlignedAppendRow := Code;
    RETURN;
END_IF
Rows := UDINT_TO_DINT(Writer.SampleCount);
AnySet := FALSE;
FOR C := 1 TO Writer.ColumnCount DO
    AnySet := AnySet OR Writer.Col[C].Staged;
END_FOR
IF Writer.State <> TSF_RECORDING THEN
    Code := TSF_E_REJECTED_BUSY;
ELSIF NOT AnySet THEN
    Code := TSF_E_REJECTED_EMPTY_ROW;
ELSIF Rows > 0 AND Timestamp <= Writer.LastTimestamp THEN
    Code := TSF_E_REJECTED_TIME_ORDER;
ELSE
    Fits := Rows < Writer.MaxRows AND TSF_T2Fits(Writer.TimeStream);
    C := 1;
    WHILE Fits AND C <= Writer.ColumnCount DO
        IF Writer.Col[C].Staged THEN
            Fits := TSF_AValueFits(Writer, C);
        END_IF
        C := C + 1;
    END_WHILE
    IF NOT Fits THEN
        Writer.Full := TRUE;
        Code := TSF_E_REJECTED_FULL;
    END_IF
END_IF
IF Code = TSF_OK THEN
    TSF_T2Append(Block, Writer.TimeStream, Timestamp);
    BitNo := Rows MOD 8;
    FOR C := 1 TO Writer.ColumnCount DO
        Pos := Writer.Col[C].BitmapStart + Rows / 8;
        IF BitNo = 0 THEN
            IF Writer.Col[C].Staged THEN
                TSF_PutByte(Block, Pos, 16#80);
            ELSE
                TSF_PutByte(Block, Pos, 16#00);
            END_IF
        ELSIF Writer.Col[C].Staged THEN
            B := TSF_GetByte(Block, Pos) OR SHR(BYTE#16#80, BitNo);
            TSF_PutByte(Block, Pos, B);
        END_IF
        IF Writer.Col[C].Staged THEN
            TSF_AAppendValue(Writer, Block, C, Timestamp);
        END_IF
    END_FOR
    IF Rows = 0 THEN
        Writer.FirstTimestamp := Timestamp;
    END_IF
    Writer.LastTimestamp := Timestamp;
    Writer.SampleCount := Writer.SampleCount + 1;
    TSF_AUpdateStatus(Writer);
ELSE
    Writer.RejectedCount := Writer.RejectedCount + 1;
    IF Code = TSF_E_REJECTED_TIME_ORDER THEN
        Writer.TimeOrderCount := Writer.TimeOrderCount + 1;
    END_IF
END_IF
FOR C := 1 TO Writer.ColumnCount DO
    Writer.Col[C].Staged := FALSE;
END_FOR
TSF_AlignedAppendRow := Code;
END_FUNCTION

(* Closes the streams, writes the heads again with the sizes and row counts, writes the file end
   and describes the message as SegCount segments of the block; no recorded data moves. *)
FUNCTION TSF_AlignedPrepare : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR
    Code : WORD;
    C : USINT;
    Seg : USINT;
    TimeEnd : DINT;
    ValueLength : DINT;
    HeadLength : DINT;
    Logical : DINT;
    TailEnd : DINT;
    Start : DINT;
END_VAR
Code := TSF_ACommon(Writer, Block);
IF Code <> TSF_OK THEN
    TSF_AlignedPrepare := Code;
    RETURN;
END_IF
IF Writer.State <> TSF_RECORDING THEN
    TSF_AlignedPrepare := TSF_E_NOT_RECORDING;
    RETURN;
END_IF
IF Writer.SampleCount = 0 THEN
    TSF_AlignedPrepare := TSF_E_NOTHING_RECORDED;
    RETURN;
END_IF
TimeEnd := TSF_T2Finish(Block, Writer.TimeStream);
Start := TSF_AWriteTimeHead(Block, Writer, TimeEnd - Writer.HeaderEnd);
Seg := 1;
Writer.SegStart[Seg] := Start;
Writer.SegLength[Seg] := TimeEnd - Start;
Logical := TimeEnd - Start;
FOR C := 1 TO Writer.ColumnCount DO
    Writer.Col[C].ChunkOffset := Logical;
    IF Writer.Col[C].Stats.Count = 0 THEN
        ValueLength := 0;
    ELSE
        CASE Writer.Col[C].DataType OF
            0: ValueLength := TSF_RFinish(Block, Writer.Col[C].BoolStream);
            1, 2: ValueLength := TSF_T2Finish(Block, Writer.Col[C].IntStream);
        ELSE
            ValueLength := TSF_GFinish(Block, Writer.Col[C].FloatStream);
        END_CASE
        ValueLength := ValueLength - Writer.Col[C].ValueStart;
    END_IF
    HeadLength := TSF_AWriteColumnHead(Block, Writer, C, UDINT_TO_DINT(Writer.SampleCount), ValueLength);
    Seg := Seg + 1;
    Writer.SegStart[Seg] := Writer.Col[C].HeadPos;
    Writer.SegLength[Seg] := HeadLength;
    Logical := Logical + HeadLength;
    IF ValueLength > 0 THEN
        Seg := Seg + 1;
        Writer.SegStart[Seg] := Writer.Col[C].ValueStart;
        Writer.SegLength[Seg] := ValueLength;
        Logical := Logical + ValueLength;
    END_IF
END_FOR
TailEnd := TSF_AWriteTail(Block, Writer, Logical);
Seg := Seg + 1;
Writer.SegStart[Seg] := Writer.TailStart;
Writer.SegLength[Seg] := TailEnd - Writer.TailStart;
Writer.SegCount := Seg;
Writer.MsgLength := Logical + (TailEnd - Writer.TailStart);
Writer.Error := FALSE;
Writer.ErrorID := TSF_OK;
TSF_ASetState(Writer, TSF_PREPARED);
TSF_AUpdateStatus(Writer);
TSF_AlignedPrepare := TSF_OK;
END_FUNCTION

(* Locks the prepared message while it is copied or sent: Prepared -> Locked. *)
FUNCTION TSF_AlignedLock : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR
    Code : WORD;
END_VAR
Code := TSF_ACommon(Writer, Block);
IF Code <> TSF_OK THEN
    TSF_AlignedLock := Code;
    RETURN;
END_IF
IF Writer.State <> TSF_PREPARED THEN
    TSF_AlignedLock := TSF_AFail(Writer, TSF_E_NOT_PREPARED);
    RETURN;
END_IF
Writer.Done := FALSE;
TSF_ASetState(Writer, TSF_LOCKED);
TSF_AlignedLock := TSF_OK;
END_FUNCTION

(* Locked -> Prepared with the same bytes, for example when the transport could not deliver
   them; Error and ErrorID are not changed. *)
FUNCTION TSF_AlignedUnlock : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR
    Code : WORD;
END_VAR
Code := TSF_ACommon(Writer, Block);
IF Code <> TSF_OK THEN
    TSF_AlignedUnlock := Code;
    RETURN;
END_IF
IF Writer.State <> TSF_LOCKED THEN
    TSF_AlignedUnlock := TSF_AFail(Writer, TSF_E_NOT_LOCKED);
    RETURN;
END_IF
TSF_ASetState(Writer, TSF_PREPARED);
TSF_AlignedUnlock := TSF_OK;
END_FUNCTION

(* Releases the block after the message was delivered: Locked -> Recording, the block is
   empty again (file start and heads kept). *)
FUNCTION TSF_AlignedRelease : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR
    Code : WORD;
END_VAR
Code := TSF_ACommon(Writer, Block);
IF Code <> TSF_OK THEN
    TSF_AlignedRelease := Code;
    RETURN;
END_IF
IF Writer.State <> TSF_LOCKED THEN
    TSF_AlignedRelease := TSF_AFail(Writer, TSF_E_NOT_LOCKED);
    RETURN;
END_IF
TSF_AResetData(Writer, Block);
Writer.Error := FALSE;
Writer.ErrorID := TSF_OK;
Writer.Done := TRUE;
TSF_ASetState(Writer, TSF_RECORDING);
TSF_AlignedRelease := TSF_OK;
END_FUNCTION

(* Copies the prepared message (its SegCount segments, in order) into Dest from its lower bound
   on; Length := MsgLength. As TSF_CopyMessage: only in Prepared or Locked, the writer is not
   changed; 16#8401 no prepared message, 16#8501 Dest smaller than the message; never 16#8502. *)
FUNCTION TSF_AlignedCopyMessage : WORD
VAR_IN_OUT
    Writer : TSF_AlignedWriter;
    Block : ARRAY[*] OF BYTE;
    Dest : ARRAY[*] OF BYTE;
END_VAR
VAR_OUTPUT
    Length : DINT;
END_VAR
VAR
    Code : WORD;
    Seg : USINT;
    I : DINT;
    Src : DINT;
    Pos : DINT;
END_VAR
Length := 0;
Code := TSF_ACommon(Writer, Block);
IF Code <> TSF_OK THEN
    TSF_AlignedCopyMessage := Code;
    RETURN;
END_IF
IF Writer.State <> TSF_PREPARED AND Writer.State <> TSF_LOCKED THEN
    TSF_AlignedCopyMessage := TSF_E_NOT_PREPARED;
    RETURN;
END_IF
IF TSF_BlockLength(Dest) < Writer.MsgLength THEN
    TSF_AlignedCopyMessage := TSF_E_BUFFER_TOO_SMALL;
    RETURN;
END_IF
Pos := LOWER_BOUND(Dest, 1);
FOR Seg := 1 TO Writer.SegCount DO
    Src := LOWER_BOUND(Block, 1) + Writer.SegStart[Seg];
    FOR I := 0 TO Writer.SegLength[Seg] - 1 DO
        Dest[Pos] := Block[Src + I];
        Pos := Pos + 1;
    END_FOR
END_FOR
Length := Writer.MsgLength;
TSF_AlignedCopyMessage := TSF_OK;
END_FUNCTION
