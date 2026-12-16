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
(* TsFile PLC writer: file layout (port of the Java Layout).
   Header = fields 1-11 with the size fields written as 0 at init and patched at prepare;
   tail = fields 14-22 with logical file offsets (the message is sent as three segments). *)

(* Bytes of the statistics after count, start and end time (Java DataType). *)
FUNCTION TSF_StatsValueBytes : DINT
VAR_INPUT
    DataType : USINT;
END_VAR
CASE DataType OF
    0: TSF_StatsValueBytes := 10;  (* BOOLEAN: first, last, sum *)
    1: TSF_StatsValueBytes := 24;  (* INT32: 4 x 4 + sum 8 *)
    3: TSF_StatsValueBytes := 24;  (* FLOAT: 4 x 4 + sum 8 *)
ELSE
    TSF_StatsValueBytes := 40;     (* INT64, DOUBLE: 4 x 8 + sum 8 *)
END_CASE
END_FUNCTION

(* Smallest value area that holds one worst-case sample (Java SeriesBlock.minValueArea). *)
FUNCTION TSF_MinValueArea : DINT
VAR_INPUT
    DataType : USINT;
END_VAR
CASE DataType OF
    0: TSF_MinValueArea := 7;
    1: TSF_MinValueArea := 16;
    2: TSF_MinValueArea := 24;
    3: TSF_MinValueArea := 11;
ELSE
    TSF_MinValueArea := 19;
END_CASE
END_FUNCTION

(* Default time-area share in percent. *)
FUNCTION TSF_DefaultShare : USINT
VAR_INPUT
    DataType : USINT;
END_VAR
CASE DataType OF
    0: TSF_DefaultShare := 75;
    1: TSF_DefaultShare := 50;
    2: TSF_DefaultShare := 40;
    3: TSF_DefaultShare := 60;
ELSE
    TSF_DefaultShare := 60;
END_CASE
END_FUNCTION

(* Encoding code: RLE (2) for BOOLEAN, TS_2DIFF (4) for INT32/INT64, GORILLA (8) else. *)
FUNCTION TSF_EncodingCode : BYTE
VAR_INPUT
    DataType : USINT;
END_VAR
CASE DataType OF
    0: TSF_EncodingCode := 16#02;
    1, 2: TSF_EncodingCode := 16#04;
ELSE
    TSF_EncodingCode := 16#08;
END_CASE
END_FUNCTION

(* Characters of the first device id segment (the table name) of a checked path. *)
FUNCTION TSF_TableNameLen : INT
VAR_INPUT
    Path : STRING(254);
END_VAR
VAR
    Wanted : INT;
    Dots : INT;
    I : INT;
END_VAR
IF TSF_PathLevels(Path) = 3 THEN
    Wanted := 2;
ELSE
    Wanted := 3;
END_IF
Dots := 0;
FOR I := 0 TO LEN(Path) - 1 DO
    IF Path[I] = 16#2E THEN
        Dots := Dots + 1;
        IF Dots = Wanted THEN
            TSF_TableNameLen := I;
            RETURN;
        END_IF
    END_IF
END_FOR
TSF_TableNameLen := LEN(Path);
END_FUNCTION

(* Bytes of the tail (Java Layout.tailSize). MeasurementChars and TableNameChars without the
   length byte; DeviceIdSize = serialised device id; StatsSize = statistics bytes. *)
FUNCTION TSF_TailSize : DINT
VAR_INPUT
    MeasurementChars : DINT;
    TableNameChars : DINT;
    DeviceIdSize : DINT;
    StatsSize : DINT;
END_VAR
VAR
    M : DINT;
    T : DINT;
END_VAR
M := 1 + MeasurementChars;
T := 1 + TableNameChars;
TSF_TailSize := 1                                (* separator *)
    + (1 + M + 1 + 1 + StatsSize)                (* timeseries metadata *)
    + 8                                          (* chunk metadata *)
    + (1 + M + 8 + 8 + 1)                        (* measurement index node *)
    + (1 + T + 1 + DeviceIdSize + 8 + 8 + 1)     (* table index + device node *)
    + 1 + 8 + 4 + 6;                             (* schemas, metaOffset, size, magic *)
END_FUNCTION

(* Writes the magic bytes 'TsFile'; returns the offset after them. *)
FUNCTION TSF_PutMagic : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Off : DINT;
END_VAR
VAR
    O : DINT;
END_VAR
O := TSF_PutByte(Block, Off, 16#54);
O := TSF_PutByte(Block, O, 16#73);
O := TSF_PutByte(Block, O, 16#46);
O := TSF_PutByte(Block, O, 16#69);
O := TSF_PutByte(Block, O, 16#6C);
TSF_PutMagic := TSF_PutByte(Block, O, 16#65);
END_FUNCTION

(* Writes fields 1-11 with zero sizes and records the header positions in the writer;
   returns the end of the header. Definition must be checked. *)
FUNCTION TSF_WriteHeader : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Writer : TSF_Writer;
    Definition : TSF_Definition;
END_VAR
VAR
    O : DINT;
END_VAR
O := TSF_PutMagic(Block, 0);
O := TSF_PutByte(Block, O, 16#04);                  (* version *)
O := TSF_PutByte(Block, O, 16#00);                  (* chunk group header *)
Writer.DevicePos := O;
O := TSF_PutDeviceId(Block, O, Definition.DevicePath);
Writer.DeviceLen := O - Writer.DevicePos;
Writer.ChunkHeaderOffset := O;
O := TSF_PutByte(Block, O, 16#05);                  (* chunk with only one page *)
Writer.MeasurementPos := O;
O := TSF_PutZstr(Block, O, Definition.Measurement, 0, LEN(Definition.Measurement));
Writer.MeasurementLen := O - Writer.MeasurementPos;
O := TSF_PutUvarint3(Block, O, 0);                  (* chunk data size *)
O := TSF_PutByte(Block, O, USINT_TO_BYTE(Definition.DataType));
O := TSF_PutByte(Block, O, 16#00);                  (* uncompressed *)
O := TSF_PutByte(Block, O, TSF_EncodingCode(Definition.DataType));
O := TSF_PutUvarint3(Block, O, 0);                  (* page uncompressed size *)
O := TSF_PutUvarint3(Block, O, 0);                  (* page compressed size *)
TSF_WriteHeader := TSF_PutUvarint3(Block, O, 0);    (* time stream length *)
END_FUNCTION

(* Fills in the size fields (Java Layout.patchSizes). *)
FUNCTION TSF_PatchSizes : BOOL
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Writer : TSF_Writer;
END_VAR
VAR_INPUT
    TimeLength : DINT;
    ValueLength : DINT;
END_VAR
VAR
    ChunkDataSize : DINT;
    PageSize : DINT;
END_VAR
ChunkDataSize := Writer.MeasurementPos + Writer.MeasurementLen;
PageSize := 3 + TimeLength + ValueLength;
TSF_PutUvarint3(Block, ChunkDataSize + 12, TimeLength);
TSF_PutUvarint3(Block, ChunkDataSize + 6, PageSize);
TSF_PutUvarint3(Block, ChunkDataSize + 9, PageSize);
TSF_PutUvarint3(Block, ChunkDataSize, 6 + PageSize);
TSF_PatchSizes := TRUE;
END_FUNCTION

(* Writes fields 14-22 at Writer.TailStart (Java Layout.writeTail). MetaOffset = logical
   file offset of the tail (lengths of segments 1 and 2). Returns the end of the tail. *)
FUNCTION TSF_WriteTail : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Writer : TSF_Writer;
END_VAR
VAR_INPUT
    MetaOffset : DINT;
END_VAR
VAR
    O : DINT;
    TimeseriesOffset : DINT;
    MeasurementNodeOffset : DINT;
    FileMetadataStart : DINT;
    FileMetadataOffset : DINT;
    TableNameLen : DINT;
END_VAR
O := TSF_PutByte(Block, Writer.TailStart, 16#02);   (* 14: separator *)
(* 15: timeseries metadata *)
TimeseriesOffset := MetaOffset + (O - Writer.TailStart);
O := TSF_PutByte(Block, O, 16#00);
O := TSF_CopyBytes(Block, Writer.MeasurementPos, O, Writer.MeasurementLen);
O := TSF_PutByte(Block, O, USINT_TO_BYTE(Writer.DataType));
O := TSF_PutUvarint(Block, O, 8);
O := TSF_StatsWrite(Block, Writer.Stats, O, Writer.DataType);
(* 16: chunk metadata: offset of the chunk header (segment 1 starts at file offset 0) *)
O := TSF_PutLWord(Block, O, DINT_TO_LWORD(Writer.ChunkHeaderOffset));
(* 17: measurement index node *)
MeasurementNodeOffset := MetaOffset + (O - Writer.TailStart);
O := TSF_PutUvarint(Block, O, 1);
O := TSF_CopyBytes(Block, Writer.MeasurementPos, O, Writer.MeasurementLen);
O := TSF_PutLWord(Block, O, DINT_TO_LWORD(TimeseriesOffset));
(* end offset = end of the timeseries metadata = start of this node *)
O := TSF_PutLWord(Block, O, DINT_TO_LWORD(MeasurementNodeOffset));
O := TSF_PutByte(Block, O, 16#03);                  (* leaf measurement *)
(* 18: file metadata: table index with one device node *)
FileMetadataStart := O;
FileMetadataOffset := MetaOffset + (O - Writer.TailStart);
O := TSF_PutUvarint(Block, O, 1);
(* table name = first segment of the device id in the header (after its 1-byte count) *)
TableNameLen := 1 + BYTE_TO_DINT(TSF_GetByte(Block, Writer.DevicePos + 1)) / 2;
O := TSF_CopyBytes(Block, Writer.DevicePos + 1, O, TableNameLen);
O := TSF_PutUvarint(Block, O, 1);
O := TSF_CopyBytes(Block, Writer.DevicePos, O, Writer.DeviceLen);
O := TSF_PutLWord(Block, O, DINT_TO_LWORD(MeasurementNodeOffset));
(* end offset = end of the measurement node = start of the file metadata *)
O := TSF_PutLWord(Block, O, DINT_TO_LWORD(FileMetadataOffset));
O := TSF_PutByte(Block, O, 16#01);                  (* leaf device *)
O := TSF_PutUvarint(Block, O, 0);                   (* 19: no table schemas *)
O := TSF_PutLWord(Block, O, DINT_TO_LWORD(MetaOffset));     (* 20 *)
O := TSF_PutDWord(Block, O, DINT_TO_DWORD(O - FileMetadataStart));   (* 21: size of 18-20 *)
TSF_WriteTail := TSF_PutMagic(Block, O);            (* 22 *)
END_FUNCTION
