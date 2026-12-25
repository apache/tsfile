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
(* TsFile PLC writer: the writer functions (port of the Java SeriesBlock).
   One TSF_Writer per series, used with the same memory block on every call. *)

(* Length of the block in bytes. *)
FUNCTION TSF_BlockLength : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
TSF_BlockLength := UPPER_BOUND(Block, 1) - LOWER_BOUND(Block, 1) + 1;
END_FUNCTION

(* Records an error in the status and returns it. *)
FUNCTION TSF_Fail : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
END_VAR
VAR_INPUT
    Code : WORD;
END_VAR
Writer.Error := TRUE;
Writer.ErrorID := Code;
TSF_Fail := Code;
END_FUNCTION

(* Checks done by every function but TSF_Init. *)
FUNCTION TSF_Common : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
END_VAR
IF Writer.State = TSF_UNINITIALISED THEN
    TSF_Common := TSF_Fail(Writer, TSF_E_NOT_INITIALISED);
ELSIF TSF_BlockLength(Block) <> Writer.BlockLength THEN
    TSF_Common := TSF_Fail(Writer, TSF_E_BLOCK_CHANGED);
ELSE
    TSF_Common := TSF_OK;
END_IF
END_FUNCTION

FUNCTION TSF_SetState : BOOL
VAR_IN_OUT
    Writer : TSF_Writer;
END_VAR
VAR_INPUT
    State : USINT;
END_VAR
Writer.State := State;
Writer.Busy := State = TSF_PREPARED OR State = TSF_LOCKED;
TSF_SetState := TRUE;
END_FUNCTION

(* End of the used part of the value area. *)
FUNCTION TSF_ValueUsed : DINT
VAR_IN_OUT
    Writer : TSF_Writer;
END_VAR
CASE Writer.DataType OF
    0: TSF_ValueUsed := TSF_RUsed(Writer.BoolStream);
    1, 2: TSF_ValueUsed := TSF_T2Used(Writer.IntStream);
ELSE
    TSF_ValueUsed := TSF_GUsed(Writer.FloatStream);
END_CASE
END_FUNCTION

(* FillLevel and SampleCount after a change. *)
FUNCTION TSF_UpdateStatus : BOOL
VAR_IN_OUT
    Writer : TSF_Writer;
END_VAR
VAR
    Used : DINT;
    DataSpace : DINT;
END_VAR
DataSpace := Writer.TailStart - Writer.HeaderEnd;
Used := (TSF_T2Used(Writer.TimeStream) - Writer.HeaderEnd) + (TSF_ValueUsed(Writer) - Writer.ValueStart);
Writer.FillLevel := LINT_TO_USINT(DINT_TO_LINT(Used) * 100 / DINT_TO_LINT(DataSpace));
Writer.SampleCount := Writer.Stats.Count;
TSF_UpdateStatus := TRUE;
END_FUNCTION

(* Empties the streams and statistics (after init and after a release). *)
FUNCTION TSF_ResetData : BOOL
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR
    I : INT;
END_VAR
TSF_T2Reset(Writer.TimeStream);
CASE Writer.DataType OF
    0: TSF_RReset(Block, Writer.BoolStream);
    1, 2: TSF_T2Reset(Writer.IntStream);
ELSE
    TSF_GReset(Writer.FloatStream);
END_CASE
TSF_StatsReset(Writer.Stats);
FOR I := 1 TO 3 DO
    Writer.SegStart[I] := 0;
    Writer.SegLength[I] := 0;
END_FOR
Writer.MsgLength := 0;
Writer.Full := FALSE;
Writer.LastTimestamp := 0;
TSF_UpdateStatus(Writer);
TSF_ResetData := TRUE;
END_FUNCTION

(* Checks the definition and the block, writes the header and prepares the areas. Allowed in
   any state but locked, and starts over; a locked writer is refused with TSF_E_LOCKED and
   nothing changes (release or unlock it first). Check order: locked, data type, time block
   size, time-area share, maximum message size, device path, measurement, block too large,
   block too small. *)
FUNCTION TSF_Init : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Definition : TSF_Definition;
END_VAR
VAR
    Empty : TSF_Writer;
    Code : WORD;
    BlockSize : USINT;
    Share : USINT;
    Size : DINT;
    DeviceIdSize : DINT;
    TailReserve : DINT;
    HeaderSize : DINT;
    DataSpace : DINT;
    TimeArea : DINT;
    ValueArea : DINT;
    HeaderEnd : DINT;
END_VAR
IF Writer.State = TSF_LOCKED THEN
    TSF_Init := TSF_E_LOCKED;
    RETURN;
END_IF
Writer := Empty;
Code := TSF_OK;
IF Definition.DataType > TSF_DOUBLE THEN
    Code := TSF_E_BAD_DATA_TYPE;
ELSIF Definition.TimeBlockSize > TSF_MAX_TIME_BLOCK_SIZE THEN
    Code := TSF_E_BAD_TIME_BLOCK_SIZE;
ELSIF Definition.TimeAreaShare > 99 THEN
    Code := TSF_E_BAD_TIME_AREA_SHARE;
ELSIF Definition.MaxMessageSize < 0 THEN
    Code := TSF_E_BAD_MAX_MESSAGE_SIZE;
ELSE
    Code := TSF_CheckDevicePath(Definition.DevicePath);
    IF Code = TSF_OK THEN
        Code := TSF_CheckMeasurement(Definition.Measurement);
    END_IF
END_IF
IF Code = TSF_OK THEN
    Size := TSF_BlockLength(Block);
    IF Definition.MaxMessageSize > 0 AND Definition.MaxMessageSize < Size THEN
        Size := Definition.MaxMessageSize;
    END_IF
    DeviceIdSize := LEN(Definition.DevicePath) + 2;
    (* header = 26 + device id + measurement (fields 1-11) *)
    HeaderSize := 6 + 1 + 1 + DeviceIdSize + 1 + 1 + LEN(Definition.Measurement) + 3 + 3 + 9;
    TailReserve := TSF_TailSize(LEN(Definition.Measurement), TSF_TableNameLen(Definition.DevicePath),
        DeviceIdSize, 4 + 16 + TSF_StatsValueBytes(Definition.DataType));
    DataSpace := Size - HeaderSize - TailReserve;
    IF Definition.TimeAreaShare = 0 THEN
        Share := TSF_DefaultShare(Definition.DataType);
    ELSE
        Share := Definition.TimeAreaShare;
    END_IF
    TimeArea := LINT_TO_DINT(DINT_TO_LINT(DataSpace) * USINT_TO_LINT(Share) / 100);
    ValueArea := DataSpace - TimeArea;
    IF DataSpace > TSF_MAX_DATA_SPACE THEN
        Code := TSF_E_BLOCK_TOO_LARGE;
    ELSIF DataSpace <= 0 OR TimeArea < 24 OR ValueArea < TSF_MinValueArea(Definition.DataType) THEN
        Code := TSF_E_BLOCK_TOO_SMALL;
    END_IF
END_IF
IF Code <> TSF_OK THEN
    TSF_Init := TSF_Fail(Writer, Code);
    RETURN;
END_IF

IF Definition.TimeBlockSize = 0 THEN
    (* automatic, from the usable size (block length or MaxMessageSize) *)
    IF Size >= TSF_AUTO_128_FROM THEN
        BlockSize := 128;
    ELSIF Size >= TSF_AUTO_64_FROM THEN
        BlockSize := 64;
    ELSE
        BlockSize := 32;
    END_IF
ELSE
    BlockSize := Definition.TimeBlockSize;
END_IF
Writer.BlockLength := TSF_BlockLength(Block);
Writer.DataType := Definition.DataType;
HeaderEnd := TSF_WriteHeader(Block, Writer, Definition);
Writer.HeaderEnd := HeaderEnd;
Writer.ValueStart := HeaderEnd + TimeArea;
Writer.TailStart := Writer.ValueStart + ValueArea;
TSF_T2Init(Writer.TimeStream, HeaderEnd, Writer.ValueStart, BlockSize, FALSE);
CASE Writer.DataType OF
    0: TSF_RInit(Block, Writer.BoolStream, Writer.ValueStart, Writer.TailStart);
    1: TSF_T2Init(Writer.IntStream, Writer.ValueStart, Writer.TailStart, BlockSize, TRUE);
    2: TSF_T2Init(Writer.IntStream, Writer.ValueStart, Writer.TailStart, BlockSize, FALSE);
    3: TSF_GInit(Writer.FloatStream, Writer.ValueStart, Writer.TailStart, FALSE);
ELSE
    TSF_GInit(Writer.FloatStream, Writer.ValueStart, Writer.TailStart, TRUE);
END_CASE
TSF_ResetData(Writer, Block);
TSF_SetState(Writer, TSF_RECORDING);
TSF_Init := TSF_OK;
END_FUNCTION

(* Rejection checks of an append (order BUSY, TYPE, TIME_ORDER, FULL, as the Java model).
   ValueType = the append function's data type, ValueFits = the value stream has room. *)
FUNCTION TSF_CheckAppend : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Timestamp : LINT;
    ValueType : USINT;
    ValueFits : BOOL;
END_VAR
VAR
    Code : WORD;
END_VAR
Code := TSF_Common(Writer, Block);
IF Code <> TSF_OK THEN
    TSF_CheckAppend := Code;
    RETURN;
END_IF
IF Writer.State <> TSF_RECORDING THEN
    Code := TSF_E_REJECTED_BUSY;
ELSIF ValueType <> Writer.DataType THEN
    Code := TSF_E_REJECTED_TYPE;
ELSIF Writer.Stats.Count > 0 AND Timestamp <= Writer.LastTimestamp THEN
    Code := TSF_E_REJECTED_TIME_ORDER;
ELSIF NOT TSF_T2Fits(Writer.TimeStream) OR NOT ValueFits THEN
    Writer.Full := TRUE;
    Code := TSF_E_REJECTED_FULL;
END_IF
IF Code <> TSF_OK THEN
    Writer.RejectedCount := Writer.RejectedCount + 1;
    IF Code = TSF_E_REJECTED_TIME_ORDER THEN
        Writer.TimeOrderCount := Writer.TimeOrderCount + 1;
    END_IF
END_IF
TSF_CheckAppend := Code;
END_FUNCTION

(* Records one sample of a BOOLEAN series. *)
FUNCTION TSF_AppendBool : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Timestamp : LINT;
    Value : BOOL;
END_VAR
VAR
    Code : WORD;
END_VAR
Code := TSF_CheckAppend(Writer, Block, Timestamp, TSF_BOOLEAN, TSF_RFits(Writer.BoolStream));
IF Code = TSF_OK THEN
    TSF_T2Append(Block, Writer.TimeStream, Timestamp);
    TSF_RAppend(Block, Writer.BoolStream, Value);
    TSF_StatsBool(Writer.Stats, Timestamp, Value);
    Writer.LastTimestamp := Timestamp;
    TSF_UpdateStatus(Writer);
END_IF
TSF_AppendBool := Code;
END_FUNCTION

(* Records one sample of an INT32 series. *)
FUNCTION TSF_AppendDInt : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Timestamp : LINT;
    Value : DINT;
END_VAR
VAR
    Code : WORD;
END_VAR
Code := TSF_CheckAppend(Writer, Block, Timestamp, TSF_INT32, TSF_T2Fits(Writer.IntStream));
IF Code = TSF_OK THEN
    TSF_T2Append(Block, Writer.TimeStream, Timestamp);
    TSF_T2Append(Block, Writer.IntStream, DINT_TO_LINT(Value));
    TSF_StatsLong(Writer.Stats, Timestamp, DINT_TO_LINT(Value), FALSE);
    Writer.LastTimestamp := Timestamp;
    TSF_UpdateStatus(Writer);
END_IF
TSF_AppendDInt := Code;
END_FUNCTION

(* Records one sample of an INT64 series. *)
FUNCTION TSF_AppendLInt : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Timestamp : LINT;
    Value : LINT;
END_VAR
VAR
    Code : WORD;
END_VAR
Code := TSF_CheckAppend(Writer, Block, Timestamp, TSF_INT64, TSF_T2Fits(Writer.IntStream));
IF Code = TSF_OK THEN
    TSF_T2Append(Block, Writer.TimeStream, Timestamp);
    TSF_T2Append(Block, Writer.IntStream, Value);
    TSF_StatsLong(Writer.Stats, Timestamp, Value, TRUE);
    Writer.LastTimestamp := Timestamp;
    TSF_UpdateStatus(Writer);
END_IF
TSF_AppendLInt := Code;
END_FUNCTION

(* Records one sample of a FLOAT series. *)
FUNCTION TSF_AppendReal : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Timestamp : LINT;
    Value : REAL;
END_VAR
VAR
    U : TSF_RealBits;
    Bits : LWORD;
    Code : WORD;
END_VAR
U.Value := Value;
Bits := DWORD_TO_LWORD(U.Bits);
Code := TSF_CheckAppend(Writer, Block, Timestamp, TSF_FLOAT, TSF_GFits(Writer.FloatStream, Bits));
IF Code = TSF_OK THEN
    TSF_T2Append(Block, Writer.TimeStream, Timestamp);
    TSF_GAppend(Block, Writer.FloatStream, Bits);
    TSF_StatsDouble(Writer.Stats, Timestamp, REAL_TO_LREAL(Value));
    Writer.LastTimestamp := Timestamp;
    TSF_UpdateStatus(Writer);
END_IF
TSF_AppendReal := Code;
END_FUNCTION

(* Records one sample of a DOUBLE series. *)
FUNCTION TSF_AppendLReal : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Timestamp : LINT;
    Value : LREAL;
END_VAR
VAR
    U : TSF_LRealBits;
    Code : WORD;
END_VAR
U.Value := Value;
Code := TSF_CheckAppend(Writer, Block, Timestamp, TSF_DOUBLE, TSF_GFits(Writer.FloatStream, U.Bits));
IF Code = TSF_OK THEN
    TSF_T2Append(Block, Writer.TimeStream, Timestamp);
    TSF_GAppend(Block, Writer.FloatStream, U.Bits);
    TSF_StatsDouble(Writer.Stats, Timestamp, Value);
    Writer.LastTimestamp := Timestamp;
    TSF_UpdateStatus(Writer);
END_IF
TSF_AppendLReal := Code;
END_FUNCTION

(* Closes the streams, writes the head again with the sizes, writes the tail and describes the
   message as three segments of the block; no recorded data moves. *)
FUNCTION TSF_Prepare : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR
    Code : WORD;
    TimeEnd : DINT;
    ValueEnd : DINT;
    TimeLength : DINT;
    ValueLength : DINT;
    MetaOffset : DINT;
    TailEnd : DINT;
    Start : DINT;
END_VAR
Code := TSF_Common(Writer, Block);
IF Code <> TSF_OK THEN
    TSF_Prepare := Code;
    RETURN;
END_IF
IF Writer.State <> TSF_RECORDING THEN
    TSF_Prepare := TSF_E_NOT_RECORDING;
    RETURN;
END_IF
IF Writer.Stats.Count = 0 THEN
    TSF_Prepare := TSF_E_NOTHING_RECORDED;
    RETURN;
END_IF
TimeEnd := TSF_T2Finish(Block, Writer.TimeStream);
CASE Writer.DataType OF
    0: ValueEnd := TSF_RFinish(Block, Writer.BoolStream);
    1, 2: ValueEnd := TSF_T2Finish(Block, Writer.IntStream);
ELSE
    ValueEnd := TSF_GFinish(Block, Writer.FloatStream);
END_CASE
TimeLength := TimeEnd - Writer.HeaderEnd;
ValueLength := ValueEnd - Writer.ValueStart;
Start := TSF_WriteHead(Block, Writer, TimeLength, ValueLength);
MetaOffset := TimeEnd - Start + ValueLength;
TailEnd := TSF_WriteTail(Block, Writer, MetaOffset);
Writer.SegStart[1] := Start;
Writer.SegLength[1] := TimeEnd - Start;
Writer.SegStart[2] := Writer.ValueStart;
Writer.SegLength[2] := ValueLength;
Writer.SegStart[3] := Writer.TailStart;
Writer.SegLength[3] := TailEnd - Writer.TailStart;
Writer.MsgLength := TimeEnd - Start + ValueLength + (TailEnd - Writer.TailStart);
Writer.Error := FALSE;
Writer.ErrorID := TSF_OK;
TSF_SetState(Writer, TSF_PREPARED);
TSF_UpdateStatus(Writer);
TSF_Prepare := TSF_OK;
END_FUNCTION

(* Locks the prepared message while it is copied or sent: Prepared -> Locked. *)
FUNCTION TSF_Lock : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR
    Code : WORD;
END_VAR
Code := TSF_Common(Writer, Block);
IF Code <> TSF_OK THEN
    TSF_Lock := Code;
    RETURN;
END_IF
IF Writer.State <> TSF_PREPARED THEN
    TSF_Lock := TSF_Fail(Writer, TSF_E_NOT_PREPARED);
    RETURN;
END_IF
Writer.Done := FALSE;
TSF_SetState(Writer, TSF_LOCKED);
TSF_Lock := TSF_OK;
END_FUNCTION

(* Locked -> Prepared with the same bytes, for example when the transport could not deliver
   them; Error and ErrorID are not changed. *)
FUNCTION TSF_Unlock : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR
    Code : WORD;
END_VAR
Code := TSF_Common(Writer, Block);
IF Code <> TSF_OK THEN
    TSF_Unlock := Code;
    RETURN;
END_IF
IF Writer.State <> TSF_LOCKED THEN
    TSF_Unlock := TSF_Fail(Writer, TSF_E_NOT_LOCKED);
    RETURN;
END_IF
TSF_SetState(Writer, TSF_PREPARED);
TSF_Unlock := TSF_OK;
END_FUNCTION

(* Releases the block after the message was delivered: Locked -> Recording, the block is
   empty again (header kept). *)
FUNCTION TSF_Release : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR
    Code : WORD;
END_VAR
Code := TSF_Common(Writer, Block);
IF Code <> TSF_OK THEN
    TSF_Release := Code;
    RETURN;
END_IF
IF Writer.State <> TSF_LOCKED THEN
    TSF_Release := TSF_Fail(Writer, TSF_E_NOT_LOCKED);
    RETURN;
END_IF
TSF_ResetData(Writer, Block);
Writer.Error := FALSE;
Writer.ErrorID := TSF_OK;
Writer.Done := TRUE;
TSF_SetState(Writer, TSF_RECORDING);
TSF_Release := TSF_OK;
END_FUNCTION

(* Copies the prepared message (its up to three segments, in order) into Dest from its lower bound
   on, for transports that need the message in one piece. Length := MsgLength. Only in
   Prepared or Locked; the writer is not changed. Refusals return the code only (Error/ErrorID are
   not set, except by the checks every function does: 16#8F01, 16#8F02): 16#8401 no prepared
   message, 16#8501 Dest smaller than the message. The byte loop cannot fail once Dest is large
   enough, so TSF_E_COPY_FAILED (16#8502, Siemens) is never returned here. *)
FUNCTION TSF_CopyMessage : WORD
VAR_IN_OUT
    Writer : TSF_Writer;
    Block : ARRAY[*] OF BYTE;
    Dest : ARRAY[*] OF BYTE;
END_VAR
VAR_OUTPUT
    Length : DINT;
END_VAR
VAR
    Code : WORD;
    Seg : INT;
    I : DINT;
    Src : DINT;
    Pos : DINT;
END_VAR
Length := 0;
Code := TSF_Common(Writer, Block);
IF Code <> TSF_OK THEN
    TSF_CopyMessage := Code;
    RETURN;
END_IF
IF Writer.State <> TSF_PREPARED AND Writer.State <> TSF_LOCKED THEN
    TSF_CopyMessage := TSF_E_NOT_PREPARED;
    RETURN;
END_IF
IF TSF_BlockLength(Dest) < Writer.MsgLength THEN
    TSF_CopyMessage := TSF_E_BUFFER_TOO_SMALL;
    RETURN;
END_IF
Pos := LOWER_BOUND(Dest, 1);
FOR Seg := 1 TO 3 DO
    Src := LOWER_BOUND(Block, 1) + Writer.SegStart[Seg];
    FOR I := 0 TO Writer.SegLength[Seg] - 1 DO
        Dest[Pos] := Block[Src + I];
        Pos := Pos + 1;
    END_FOR
END_FOR
Length := Writer.MsgLength;
TSF_CopyMessage := TSF_OK;
END_FUNCTION
