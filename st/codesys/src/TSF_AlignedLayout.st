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
(* TsFile PLC writer: file layout of an aligned device (port of the Java AlignedLayout).
   File start = magic, version, chunk group header, device id and the time chunk header; one
   head per column (value chunk header up to the row count); file end = separator, time column
   entry, column entries in name order, index node, file metadata. The heads are reserved at init
   with three bytes per size field and written again at prepare with the sizes in the shortest
   varint form, each ending where it ended before; all offsets in the file end are logical file
   offsets (positions in the concatenated segments). *)

(* Writes the file start with the time chunk header (sizes reserved); records the device id and the
   chunk position in the writer; returns the end. Definition must be checked. *)
FUNCTION TSF_AWriteFileStart : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Writer : TSF_AlignedWriter;
    Definition : TSF_AlignedDefinition;
END_VAR
VAR
    O : DINT;
END_VAR
O := TSF_PutMagic(Block, 0);
O := TSF_PutByte(Block, O, 16#04);                  (* version *)
O := TSF_PutByte(Block, O, 16#00);                  (* chunk group header *)
Writer.FileStart := 0;
Writer.DevicePos := O;
O := TSF_PutDeviceId(Block, O, Definition.DevicePath);
Writer.DeviceLen := O - Writer.DevicePos;
Writer.TimeChunkOffset := O;
O := TSF_PutByte(Block, O, 16#85);                  (* time chunk with only one page *)
O := TSF_PutByte(Block, O, 16#00);                  (* empty name *)
O := TSF_PutUvarint3(Block, O, 0);                  (* chunk data size *)
O := TSF_PutByte(Block, O, 16#06);                  (* VECTOR *)
O := TSF_PutByte(Block, O, 16#00);                  (* uncompressed *)
O := TSF_PutByte(Block, O, 16#04);                  (* TS_2DIFF *)
O := TSF_PutUvarint3(Block, O, 0);                  (* page uncompressed size *)
TSF_AWriteFileStart := TSF_PutUvarint3(Block, O, 0); (* page compressed size *)
END_FUNCTION

(* Reserves the head of column C (value chunk header up to the row count) at its
   HeadStart; returns its end (= BitmapStart). *)
FUNCTION TSF_AWriteHead : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Writer : TSF_AlignedWriter;
END_VAR
VAR_INPUT
    C : USINT;
    Name : STRING(63);
END_VAR
VAR
    O : DINT;
END_VAR
Writer.Col[C].HeadPos := Writer.Col[C].HeadStart;
O := TSF_PutByte(Block, Writer.Col[C].HeadStart, 16#45);   (* value chunk with only one page *)
O := TSF_PutZstr(Block, O, Name, 0, LEN(Name));
Writer.Col[C].NameLen := O - (Writer.Col[C].HeadStart + 1);
O := TSF_PutUvarint3(Block, O, 0);                  (* chunk data size *)
O := TSF_PutByte(Block, O, USINT_TO_BYTE(Writer.Col[C].DataType));
O := TSF_PutByte(Block, O, 16#00);                  (* uncompressed *)
O := TSF_PutByte(Block, O, TSF_EncodingCode(Writer.Col[C].DataType));
O := TSF_PutUvarint3(Block, O, 0);                  (* page uncompressed size *)
O := TSF_PutUvarint3(Block, O, 0);                  (* page compressed size *)
TSF_AWriteHead := TSF_PutDWord(Block, O, 0);        (* row count *)
END_FUNCTION

(* Writes the file start and the time chunk header again with the sizes in the shortest varint
   form, ending at Writer.HeaderEnd (Java AlignedLayout.writeTimeHead). The bytes up to the time
   chunk's name are moved from Writer.FileStart; FileStart and DevicePos follow them. Returns the
   block position where the message starts. *)
FUNCTION TSF_AWriteTimeHead : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Writer : TSF_AlignedWriter;
END_VAR
VAR_INPUT
    TimeLength : DINT;
END_VAR
VAR
    ChunkDataSize : DINT;
    Start : DINT;
    PrefixLen : DINT;
    O : DINT;
END_VAR
ChunkDataSize := 2 * TSF_UvarintSize(DINT_TO_UDINT(TimeLength)) + TimeLength;
Start := 9 - TSF_UvarintSize(DINT_TO_UDINT(ChunkDataSize))
    - 2 * TSF_UvarintSize(DINT_TO_UDINT(TimeLength));
(* magic .. device id, time chunk marker, empty name *)
PrefixLen := Writer.DevicePos + Writer.DeviceLen + 2 - Writer.FileStart;
TSF_MoveBytes(Block, Writer.FileStart, Start, PrefixLen);
Writer.DevicePos := Writer.DevicePos + Start - Writer.FileStart;
Writer.FileStart := Start;
O := TSF_PutUvarint(Block, Start + PrefixLen, DINT_TO_UDINT(ChunkDataSize));
O := TSF_PutByte(Block, O, 16#06);                  (* VECTOR *)
O := TSF_PutByte(Block, O, 16#00);                  (* uncompressed *)
O := TSF_PutByte(Block, O, 16#04);                  (* TS_2DIFF *)
O := TSF_PutUvarint(Block, O, DINT_TO_UDINT(TimeLength));   (* page uncompressed size *)
O := TSF_PutUvarint(Block, O, DINT_TO_UDINT(TimeLength));   (* page compressed size *)
TSF_AWriteTimeHead := Start;
END_FUNCTION

(* Writes the head of column C again with the sizes in the shortest varint form and the row count,
   ending at its BitmapStart (Java AlignedLayout.writeColumnHead). ValueLength = 0: a column
   without values in this message, written as a chunk header with data size 0, ending where the
   reserved chunk header ended. The marker and name are moved from Col[C].HeadPos, which follows
   them. Returns the length of the column's head segment, which starts at Col[C].HeadPos. *)
FUNCTION TSF_AWriteColumnHead : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Writer : TSF_AlignedWriter;
END_VAR
VAR_INPUT
    C : USINT;
    Rows : DINT;
    ValueLength : DINT;
END_VAR
VAR
    Bitmap : DINT;
    Page : DINT;
    ChunkDataSize : DINT;
    Start : DINT;
    PrefixLen : DINT;
    O : DINT;
END_VAR
PrefixLen := 1 + Writer.Col[C].NameLen;              (* marker and name *)
IF ValueLength = 0 THEN
    Start := Writer.Col[C].HeadStart + 2;            (* data size 0 takes 1 of 3 bytes *)
ELSE
    Bitmap := (Rows + 7) / 8;
    Page := 4 + Bitmap + ValueLength;
    ChunkDataSize := 2 * TSF_UvarintSize(DINT_TO_UDINT(Page)) + Page;
    Start := Writer.Col[C].HeadStart + 9 - TSF_UvarintSize(DINT_TO_UDINT(ChunkDataSize))
        - 2 * TSF_UvarintSize(DINT_TO_UDINT(Page));
END_IF
TSF_MoveBytes(Block, Writer.Col[C].HeadPos, Start, PrefixLen);
Writer.Col[C].HeadPos := Start;
O := Start + PrefixLen;
IF ValueLength = 0 THEN
    O := TSF_PutUvarint(Block, O, 0);
ELSE
    O := TSF_PutUvarint(Block, O, DINT_TO_UDINT(ChunkDataSize));
END_IF
O := TSF_PutByte(Block, O, USINT_TO_BYTE(Writer.Col[C].DataType));
O := TSF_PutByte(Block, O, 16#00);                  (* uncompressed *)
O := TSF_PutByte(Block, O, TSF_EncodingCode(Writer.Col[C].DataType));
IF ValueLength = 0 THEN
    TSF_AWriteColumnHead := O - Start;
    RETURN;
END_IF
O := TSF_PutUvarint(Block, O, DINT_TO_UDINT(Page));   (* page uncompressed size *)
O := TSF_PutUvarint(Block, O, DINT_TO_UDINT(Page));   (* page compressed size *)
O := TSF_PutDWord(Block, O, DINT_TO_DWORD(Rows));   (* row count; ends at BitmapStart *)
TSF_AWriteColumnHead := O - Start + Bitmap;
END_FUNCTION

(* Statistics of a column without values, as the standard writer writes them: count 0, start
   time MAX, end time MIN, value bytes 0. Returns the end. *)
FUNCTION TSF_AWriteEmptyStats : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
END_VAR
VAR_INPUT
    Off : DINT;
    DataType : USINT;
END_VAR
VAR
    O : DINT;
    I : DINT;
END_VAR
O := TSF_PutUvarint(Block, Off, 0);
O := TSF_PutLWord(Block, O, 16#7FFFFFFFFFFFFFFF);
O := TSF_PutLWord(Block, O, 16#8000000000000000);
FOR I := 1 TO TSF_StatsValueBytes(DataType) DO
    O := TSF_PutByte(Block, O, 0);
END_FOR
TSF_AWriteEmptyStats := O;
END_FUNCTION

(* Writes the file end at Writer.TailStart. MetaOffset = logical file offset of the file end (sum of
   all segments before it); the columns' ChunkOffset must be set. Returns the end. *)
FUNCTION TSF_AWriteTail : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Writer : TSF_AlignedWriter;
END_VAR
VAR_INPUT
    MetaOffset : DINT;
END_VAR
VAR
    O : DINT;
    K : USINT;
    C : USINT;
    TimeEntryOffset : DINT;
    NodeOffset : DINT;
    FileMetadataStart : DINT;
    FileMetadataOffset : DINT;
    TableNameLen : DINT;
END_VAR
O := TSF_PutByte(Block, Writer.TailStart, 16#02);   (* separator *)
(* time column *)
TimeEntryOffset := MetaOffset + (O - Writer.TailStart);
O := TSF_PutByte(Block, O, 16#80);                  (* time column mask *)
O := TSF_PutByte(Block, O, 16#00);                  (* empty name *)
O := TSF_PutByte(Block, O, 16#06);                  (* VECTOR *)
O := TSF_PutUvarint(Block, O, 8);                   (* chunk metadata size *)
O := TSF_PutUvarint(Block, O, Writer.SampleCount);
O := TSF_PutLWord(Block, O, LINT_TO_LWORD(Writer.FirstTimestamp));
O := TSF_PutLWord(Block, O, LINT_TO_LWORD(Writer.LastTimestamp));
O := TSF_PutLWord(Block, O, DINT_TO_LWORD(Writer.TimeChunkOffset));
(* value columns by name *)
FOR K := 1 TO Writer.ColumnCount DO
    C := Writer.NameOrder[K];
    O := TSF_PutByte(Block, O, 16#40);              (* value column mask *)
    O := TSF_CopyBytes(Block, Writer.Col[C].HeadPos + 1, O, Writer.Col[C].NameLen);
    O := TSF_PutByte(Block, O, USINT_TO_BYTE(Writer.Col[C].DataType));
    O := TSF_PutUvarint(Block, O, 8);
    IF Writer.Col[C].Stats.Count > 0 THEN
        O := TSF_StatsWrite(Block, Writer.Col[C].Stats, O, Writer.Col[C].DataType);
    ELSE
        O := TSF_AWriteEmptyStats(Block, O, Writer.Col[C].DataType);
    END_IF
    O := TSF_PutLWord(Block, O, DINT_TO_LWORD(Writer.Col[C].ChunkOffset));
END_FOR
(* measurement index node *)
NodeOffset := MetaOffset + (O - Writer.TailStart);
O := TSF_PutUvarint(Block, O, 1);
O := TSF_PutByte(Block, O, 16#00);                  (* empty name *)
O := TSF_PutLWord(Block, O, DINT_TO_LWORD(TimeEntryOffset));
(* end offset = end of the column entries = start of this node *)
O := TSF_PutLWord(Block, O, DINT_TO_LWORD(NodeOffset));
O := TSF_PutByte(Block, O, 16#03);                  (* leaf measurement *)
(* file metadata: table index with one device node *)
FileMetadataStart := O;
FileMetadataOffset := MetaOffset + (O - Writer.TailStart);
O := TSF_PutUvarint(Block, O, 1);
(* table name = first segment of the device id in the file start (after its 1-byte count) *)
TableNameLen := 1 + BYTE_TO_DINT(TSF_GetByte(Block, Writer.DevicePos + 1)) / 2;
O := TSF_CopyBytes(Block, Writer.DevicePos + 1, O, TableNameLen);
O := TSF_PutUvarint(Block, O, 1);
O := TSF_CopyBytes(Block, Writer.DevicePos, O, Writer.DeviceLen);
O := TSF_PutLWord(Block, O, DINT_TO_LWORD(NodeOffset));
(* end offset = end of the index node = start of the file metadata *)
O := TSF_PutLWord(Block, O, DINT_TO_LWORD(FileMetadataOffset));
O := TSF_PutByte(Block, O, 16#01);                  (* leaf device *)
O := TSF_PutUvarint(Block, O, 0);                   (* no table schemas *)
O := TSF_PutLWord(Block, O, DINT_TO_LWORD(MetaOffset));
O := TSF_PutDWord(Block, O, DINT_TO_DWORD(O - FileMetadataStart));
TSF_AWriteTail := TSF_PutMagic(Block, O);
END_FUNCTION
