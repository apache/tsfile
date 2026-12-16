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
(* Test code: CRC-32 (IEEE 802.3, reflected, polynomial 16#EDB88320, init and final XOR
   16#FFFFFFFF) over a range of the message. The message is the writer's segments in order;
   positions are logical message offsets, the CRC continues across segment borders. The state
   is kept in TSF_Crc32State, so a long range can be processed over several cycles. *)

TYPE TSF_Crc32State :
STRUCT
    (* running value (not yet XORed) *)
    Crc : DWORD;
    (* next logical message offset and the end of the range *)
    Pos : DINT;
    EndPos : DINT;
    Done : BOOL;
    (* final CRC, valid when Done *)
    Result : DWORD;
END_STRUCT
END_TYPE

(* Block offset of logical message offset I (I < Writer.MsgLength). *)
FUNCTION TSF_MsgOffset : DINT
VAR_IN_OUT
    Writer : TSF_Writer;
END_VAR
VAR_INPUT
    I : DINT;
END_VAR
IF I < Writer.SegLength[1] THEN
    TSF_MsgOffset := Writer.SegStart[1] + I;
ELSIF I < Writer.SegLength[1] + Writer.SegLength[2] THEN
    TSF_MsgOffset := Writer.SegStart[2] + (I - Writer.SegLength[1]);
ELSE
    TSF_MsgOffset := Writer.SegStart[3] + (I - Writer.SegLength[1] - Writer.SegLength[2]);
END_IF
END_FUNCTION

(* Byte I of the message. *)
FUNCTION TSF_MsgByte : BYTE
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Writer : TSF_Writer;
END_VAR
VAR_INPUT
    I : DINT;
END_VAR
TSF_MsgByte := TSF_GetByte(Block, TSF_MsgOffset(Writer, I));
END_FUNCTION

(* Starts a CRC over the logical message range [From, EndPos). *)
FUNCTION TSF_Crc32Start : BOOL
VAR_IN_OUT
    CrcState : TSF_Crc32State;
END_VAR
VAR_INPUT
    FromPos : DINT;
    EndPos : DINT;
END_VAR
CrcState.Crc := 16#FFFFFFFF;
CrcState.Pos := FromPos;
CrcState.EndPos := EndPos;
CrcState.Done := FromPos >= EndPos;
CrcState.Result := 0;
TSF_Crc32Start := TRUE;
END_FUNCTION

(* Processes up to MaxBytesPerCall bytes (0 = all); returns TRUE when the range is done,
   then CrcState.Result holds the CRC. *)
FUNCTION TSF_Crc32Run : BOOL
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Writer : TSF_Writer;
    CrcState : TSF_Crc32State;
END_VAR
VAR_INPUT
    MaxBytesPerCall : DINT;
END_VAR
VAR
    Stop : DINT;
    BitNo : INT;
    C : DWORD;
END_VAR
Stop := CrcState.EndPos;
IF MaxBytesPerCall > 0 AND CrcState.Pos + MaxBytesPerCall < Stop THEN
    Stop := CrcState.Pos + MaxBytesPerCall;
END_IF
C := CrcState.Crc;
WHILE CrcState.Pos < Stop DO
    C := C XOR BYTE_TO_DWORD(TSF_MsgByte(Block, Writer, CrcState.Pos));
    FOR BitNo := 1 TO 8 DO
        IF (C AND 1) <> 0 THEN
            C := SHR(C, 1) XOR 16#EDB88320;
        ELSE
            C := SHR(C, 1);
        END_IF
    END_FOR
    CrcState.Pos := CrcState.Pos + 1;
END_WHILE
CrcState.Crc := C;
IF CrcState.Pos >= CrcState.EndPos THEN
    CrcState.Done := TRUE;
    CrcState.Result := C XOR 16#FFFFFFFF;
END_IF
TSF_Crc32Run := CrcState.Done;
END_FUNCTION

(* CRC-32 of the whole message in one call; 0 if the writer holds no message. *)
FUNCTION TSF_MessageCrc : DWORD
VAR_IN_OUT
    Block : ARRAY[*] OF BYTE;
    Writer : TSF_Writer;
END_VAR
VAR
    CrcState : TSF_Crc32State;
END_VAR
IF Writer.State <> TSF_PREPARED AND Writer.State <> TSF_SENDING THEN
    TSF_MessageCrc := 0;
    RETURN;
END_IF
TSF_Crc32Start(CrcState, 0, Writer.MsgLength);
TSF_Crc32Run(Block, Writer, CrcState, 0);
TSF_MessageCrc := CrcState.Result;
END_FUNCTION
