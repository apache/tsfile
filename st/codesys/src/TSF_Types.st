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
(* TsFile PLC writer: data types. *)

(* Series definition, input of TSF_Init. *)
TYPE TSF_Definition :
STRUCT
    (* Tree path, >= 3 levels starting with root, levels only A-Z a-z 0-9 _,
       each serialised segment <= 63 bytes *)
    DevicePath : STRING(254);
    (* 1-63 characters A-Z a-z 0-9 _ *)
    Measurement : STRING(63);
    (* TSF_BOOLEAN, TSF_INT32, TSF_INT64, TSF_FLOAT or TSF_DOUBLE *)
    DataType : USINT;
    (* 0 = automatic: 32 below 3 KB usable block size, 64 below 8 KB, 128 from 8 KB; else 1-128 *)
    TimeBlockSize : USINT;
    (* 0 = default per type (BOOLEAN 75, INT32 50, INT64 40, FLOAT 60, DOUBLE 60), else 1-99 *)
    TimeAreaShare : USINT;
    (* 0 = no limit, else the writer uses only that many bytes of the block *)
    MaxMessageSize : DINT;
END_STRUCT
END_TYPE

(* State of one TS_2DIFF stream (Java Ts2Diff): the time stream, or INT32/INT64 values. *)
TYPE TSF_Ts2DiffState :
STRUCT
    (* area [Start, Limit) in the block *)
    Start : DINT;
    LimitPos : DINT;
    (* 32-bit variant (INT32 values): 4-byte header fields and deltas *)
    IsInt32 : BOOL;
    (* deltas per block, 1-128 *)
    BlockSize : USINT;
    (* start of the open block, or the end of the stream if no block is open *)
    Write : DINT;
    Open : BOOL;
    (* deltas in the open block *)
    Pending : DINT;
    First : LINT;
    Previous : LINT;
    MinDelta : LINT;
END_STRUCT
END_TYPE

(* State of the GORILLA stream (Java Gorilla), FLOAT or DOUBLE. *)
TYPE TSF_GorillaState :
STRUCT
    Start : DINT;
    LimitBits : DINT;
    IsDouble : BOOL;
    BitPos : DINT;
    FirstWritten : BOOL;
    (* raw bits of the previous value *)
    Stored : LWORD;
    (* 255 = none stored yet *)
    StoredLeading : USINT;
    StoredTrailing : USINT;
END_STRUCT
END_TYPE

(* State of the BOOLEAN stream (Java RleBoolean). *)
TYPE TSF_RleState :
STRUCT
    Start : DINT;
    LimitPos : DINT;
    Write : DINT;
    (* -1 = no run open *)
    RunStart : DINT;
    Groups : USINT;
    BitsInGroup : USINT;
END_STRUCT
END_TYPE

(* Running statistics (Java Statistics). *)
TYPE TSF_Stats :
STRUCT
    Count : UDINT;
    StartTime : LINT;
    EndTime : LINT;
    (* BOOLEAN, INT32, INT64 *)
    MinL : LINT;
    MaxL : LINT;
    FirstL : LINT;
    LastL : LINT;
    (* sum of BOOLEAN and INT32 values *)
    SumL : LINT;
    (* FLOAT, DOUBLE; SumD is also the INT64 sum *)
    MinD : LREAL;
    MaxD : LREAL;
    FirstD : LREAL;
    LastD : LREAL;
    SumD : LREAL;
END_STRUCT
END_TYPE

(* One writer instance per series. The program reads the status fields and the message
   segments; it never writes to this structure. *)
TYPE TSF_Writer :
STRUCT
    (* ---- status ---- *)
    (* 0 uninitialised, 1 recording, 2 prepared, 3 locked *)
    State : USINT;
    Busy : BOOL;
    Done : BOOL;
    Error : BOOL;
    ErrorID : WORD;
    (* used share of the data space in percent *)
    FillLevel : USINT;
    Full : BOOL;
    RejectedCount : UDINT;
    (* samples (rows) refused because their time was not after the last recorded one, since init;
       also counted in RejectedCount *)
    TimeOrderCount : UDINT;
    SampleCount : UDINT;

    (* ---- message (valid while prepared or locked), 0-based offsets into the block ---- *)
    SegStart : ARRAY[1..3] OF DINT;
    SegLength : ARRAY[1..3] OF DINT;
    MsgLength : DINT;

    (* ---- layout, set by TSF_Init ---- *)
    BlockLength : DINT;
    DataType : USINT;
    HeaderEnd : DINT;
    ValueStart : DINT;
    TailStart : DINT;
    ChunkHeaderOffset : DINT;
    (* start of the head in the block: 0 after TSF_Init, the saving of the shortest size
       fields after TSF_Prepare (the head is moved there) *)
    HeadStart : DINT;
    (* serialised device id and measurement (zstr incl. length byte) in the header;
       the tail copies them from there *)
    DevicePos : DINT;
    DeviceLen : DINT;
    MeasurementPos : DINT;
    MeasurementLen : DINT;
    LastTimestamp : LINT;

    (* ---- streams and statistics ---- *)
    TimeStream : TSF_Ts2DiffState;
    IntStream : TSF_Ts2DiffState;
    FloatStream : TSF_GorillaState;
    BoolStream : TSF_RleState;
    Stats : TSF_Stats;
END_STRUCT
END_TYPE

(* Aligned device definition, input of TSF_AlignedInit. *)
TYPE TSF_AlignedDefinition :
STRUCT
    (* rules of TSF_Definition.DevicePath *)
    DevicePath : STRING(254);
    (* 1..TSF_MAX_COLUMNS *)
    ColumnCount : USINT;
    (* per column: 1-63 characters A-Z a-z 0-9 _, all different *)
    Name : ARRAY[1..TSF_MAX_COLUMNS] OF STRING(63);
    (* per column: TSF_BOOLEAN .. TSF_DOUBLE *)
    DataType : ARRAY[1..TSF_MAX_COLUMNS] OF USINT;
    (* per column: weight of its value area, 0 = default per type (BOOLEAN 4, INT32 12, INT64 18,
       FLOAT 8, DOUBLE 8) *)
    Weight : ARRAY[1..TSF_MAX_COLUMNS] OF USINT;
    (* weight of the time area, 0 = default 12 *)
    TimeWeight : USINT;
    (* TS_2DIFF block size of the time and integer streams: 0 = automatic per stream (the largest of
       128, 64, 32, 16, 8 whose open block takes at most half of its area), else 1-128 *)
    TimeBlockSize : USINT;
    (* most rows in one message: 0 = automatic (8 x space / (2 + 5 x ColumnCount)) *)
    MaxRows : DINT;
    (* 0 = no limit, else the writer uses only that many bytes of the block *)
    MaxMessageSize : DINT;
END_STRUCT
END_TYPE

(* State of one column of an aligned writer (used only through the TSF_Aligned... functions). *)
TYPE TSF_AlignedColumn :
STRUCT
    DataType : USINT;
    (* areas in the block: head (chunk header up to the row count), bitmap, values [ValueStart,
       ValueLimit) *)
    HeadStart : DINT;
    BitmapStart : DINT;
    ValueStart : DINT;
    ValueLimit : DINT;
    (* where the head currently starts: HeadStart after init, moved by the prepare to start after
       the bytes its shortest size fields save *)
    HeadPos : DINT;
    (* serialised name (zstr incl. length byte) in the head; the file end copies it from there *)
    NameLen : DINT;
    (* logical file offset of the chunk header, set by the prepare *)
    ChunkOffset : DINT;
    (* the stream of the column's type *)
    IntStream : TSF_Ts2DiffState;
    FloatStream : TSF_GorillaState;
    BoolStream : TSF_RleState;
    Stats : TSF_Stats;
    (* value set for the next row: BOOLEAN 0/1, INT32/INT64 the value, FLOAT/DOUBLE the raw bits *)
    Staged : BOOL;
    StagedBits : LWORD;
END_STRUCT
END_TYPE

(* One aligned writer per device. The program reads the status fields and the message segments;
   it never writes to this structure. *)
TYPE TSF_AlignedWriter :
STRUCT
    (* ---- status (as TSF_Writer; SampleCount = rows) ---- *)
    State : USINT;
    Busy : BOOL;
    Done : BOOL;
    Error : BOOL;
    ErrorID : WORD;
    (* largest used share of the time area, a value area or the row limit, in percent *)
    FillLevel : USINT;
    Full : BOOL;
    RejectedCount : UDINT;
    (* samples (rows) refused because their time was not after the last recorded one, since init;
       also counted in RejectedCount *)
    TimeOrderCount : UDINT;
    SampleCount : UDINT;

    (* ---- message (valid while prepared or locked), 0-based offsets into the block ---- *)
    SegCount : USINT;
    SegStart : ARRAY[1..2 * TSF_MAX_COLUMNS + 2] OF DINT;
    SegLength : ARRAY[1..2 * TSF_MAX_COLUMNS + 2] OF DINT;
    MsgLength : DINT;

    (* ---- layout, set by TSF_AlignedInit ---- *)
    BlockLength : DINT;
    ColumnCount : USINT;
    (* where the file start currently is: 0 after init, moved by the prepare (see HeadPos) *)
    FileStart : DINT;
    DevicePos : DINT;
    DeviceLen : DINT;
    TimeChunkOffset : DINT;
    HeaderEnd : DINT;
    TimeLimit : DINT;
    TailStart : DINT;
    MaxRows : DINT;
    (* columns sorted by name (unsigned byte order) for the file end *)
    NameOrder : ARRAY[1..TSF_MAX_COLUMNS] OF USINT;

    (* ---- data ---- *)
    FirstTimestamp : LINT;
    LastTimestamp : LINT;
    TimeStream : TSF_Ts2DiffState;
    Col : ARRAY[1..TSF_MAX_COLUMNS] OF TSF_AlignedColumn;
END_STRUCT
END_TYPE

(* Bit view of a REAL. *)
TYPE TSF_RealBits :
UNION
    Value : REAL;
    Bits : DWORD;
END_UNION
END_TYPE

(* Bit view of an LREAL. *)
TYPE TSF_LRealBits :
UNION
    Value : LREAL;
    Bits : LWORD;
END_UNION
END_TYPE
