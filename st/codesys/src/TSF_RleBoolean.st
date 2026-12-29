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
(* TsFile PLC writer: BOOLEAN stream (port of the Java RleBoolean): uvarint3 stream length, bit width 01, then bit-packed runs only. A run is a
   header byte ((groups << 1) | 1), the number of values in its last group (1-8), and up to
   63 groups of 8 values, first value in bit 7. The two run header bytes are reserved when the
   run starts and written when it ends. *)

(* Writes the stream header and sets up an empty stream in [Start, Limit). *)
FUNCTION TSF_RInit : BOOL
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Stream : TSF_RleState;
END_VAR
VAR_INPUT
    Start : DINT;
    LimitPos : DINT;
END_VAR
Stream.Start := Start;
Stream.LimitPos := LimitPos;
TSF_RInit := TSF_RReset(Block, Stream);
END_FUNCTION

FUNCTION TSF_RReset : BOOL
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Stream : TSF_RleState;
END_VAR
TSF_PutUvarint3(Block, Stream.Start, 0);
TSF_PutByte(Block, Stream.Start + 3, 16#01);
Stream.Write := Stream.Start + 4;
Stream.RunStart := -1;
Stream.Groups := 0;
Stream.BitsInGroup := 0;
TSF_RReset := TRUE;
END_FUNCTION

FUNCTION TSF_RNeedsNewRun : BOOL
VAR_IN_OUT
    Stream : TSF_RleState;
END_VAR
TSF_RNeedsNewRun := Stream.RunStart < 0 OR (Stream.Groups = 63 AND Stream.BitsInGroup = 8);
END_FUNCTION

FUNCTION TSF_RFits : BOOL
VAR_IN_OUT
    Stream : TSF_RleState;
END_VAR
IF TSF_RNeedsNewRun(Stream) THEN
    TSF_RFits := Stream.Write + 3 <= Stream.LimitPos;
ELSIF Stream.BitsInGroup = 8 THEN
    TSF_RFits := Stream.Write + 1 <= Stream.LimitPos;
ELSE
    TSF_RFits := TRUE;
END_IF
END_FUNCTION

FUNCTION TSF_RCloseRun : BOOL
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Stream : TSF_RleState;
END_VAR
TSF_PutByte(Block, Stream.RunStart, USINT_TO_BYTE(Stream.Groups * 2 + 1));
TSF_PutByte(Block, Stream.RunStart + 1, USINT_TO_BYTE(Stream.BitsInGroup));
TSF_RCloseRun := TRUE;
END_FUNCTION

FUNCTION TSF_RAppend : BOOL
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Stream : TSF_RleState;
END_VAR
VAR_INPUT
    Value : BOOL;
END_VAR
IF TSF_RNeedsNewRun(Stream) THEN
    IF Stream.RunStart >= 0 THEN
        TSF_RCloseRun(Block, Stream);
    END_IF
    Stream.RunStart := Stream.Write;
    Stream.Write := Stream.Write + 2;
    Stream.Groups := 0;
    Stream.BitsInGroup := 8;
END_IF
IF Stream.BitsInGroup = 8 THEN
    Stream.Write := TSF_PutByte(Block, Stream.Write, 0);
    Stream.Groups := Stream.Groups + 1;
    Stream.BitsInGroup := 0;
END_IF
TSF_PutBits(Block, (Stream.Write - 1) * 8 + USINT_TO_DINT(Stream.BitsInGroup), BOOL_TO_LWORD(Value), 1);
Stream.BitsInGroup := Stream.BitsInGroup + 1;
TSF_RAppend := TRUE;
END_FUNCTION

(* Closes the open run and fills in the stream length; returns the end of the stream. *)
FUNCTION TSF_RFinish : DINT
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Stream : TSF_RleState;
END_VAR
IF Stream.RunStart >= 0 THEN
    TSF_RCloseRun(Block, Stream);
END_IF
TSF_PutUvarint3(Block, Stream.Start, Stream.Write - (Stream.Start + 3));
TSF_RFinish := Stream.Write;
END_FUNCTION

FUNCTION TSF_RUsed : DINT
VAR_IN_OUT
    Stream : TSF_RleState;
END_VAR
TSF_RUsed := Stream.Write;
END_FUNCTION
