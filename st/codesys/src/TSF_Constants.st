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
(* TsFile PLC writer: constants. *)
VAR_GLOBAL CONSTANT
    (* data types = TsFile type codes *)
    TSF_BOOLEAN : USINT := 0;
    TSF_INT32 : USINT := 1;
    TSF_INT64 : USINT := 2;
    TSF_FLOAT : USINT := 3;
    TSF_DOUBLE : USINT := 4;

    (* writer states *)
    TSF_UNINITIALISED : USINT := 0;
    TSF_RECORDING : USINT := 1;
    TSF_PREPARED : USINT := 2;
    TSF_LOCKED : USINT := 3;

    (* results and error numbers *)
    TSF_OK : WORD := 16#0000;
    TSF_E_BLOCK_TOO_SMALL : WORD := 16#8101;
    TSF_E_BLOCK_TOO_LARGE : WORD := 16#8102;
    TSF_E_BAD_DEVICE_PATH : WORD := 16#8103;
    TSF_E_BAD_MEASUREMENT : WORD := 16#8104;
    TSF_E_BAD_DATA_TYPE : WORD := 16#8105;
    TSF_E_BAD_TIME_BLOCK_SIZE : WORD := 16#8106;
    TSF_E_BAD_TIME_AREA_SHARE : WORD := 16#8107;
    TSF_E_BAD_MAX_MESSAGE_SIZE : WORD := 16#8108;
    (* aligned writer: ColumnCount 0 or above TSF_MAX_COLUMNS; two columns with the same name;
       MaxRows negative or too large for the block *)
    TSF_E_BAD_COLUMN_COUNT : WORD := 16#8109;
    TSF_E_DUPLICATE_MEASUREMENT : WORD := 16#810A;
    TSF_E_BAD_MAX_ROWS : WORD := 16#810B;
    (* init of a locked writer: release or unlock it first *)
    TSF_E_LOCKED : WORD := 16#810C;
    TSF_E_REJECTED_BUSY : WORD := 16#8201;
    TSF_E_REJECTED_FULL : WORD := 16#8202;
    TSF_E_REJECTED_TIME_ORDER : WORD := 16#8203;
    TSF_E_REJECTED_TYPE : WORD := 16#8204;
    (* aligned writer: AppendRow with no value set; Set... with a column outside 1..ColumnCount *)
    TSF_E_REJECTED_EMPTY_ROW : WORD := 16#8205;
    TSF_E_BAD_COLUMN : WORD := 16#8206;
    TSF_E_NOTHING_RECORDED : WORD := 16#8301;
    TSF_E_NOT_RECORDING : WORD := 16#8302;
    TSF_E_NOT_PREPARED : WORD := 16#8401;
    TSF_E_NOT_LOCKED : WORD := 16#8402;
    (* TSF_CopyMessage; 16#8502: a block move failed (Siemens only, the Codesys copy cannot fail
       once the buffer is large enough) *)
    TSF_E_BUFFER_TOO_SMALL : WORD := 16#8501;
    TSF_E_COPY_FAILED : WORD := 16#8502;
    TSF_E_BLOCK_CHANGED : WORD := 16#8F01;
    TSF_E_NOT_INITIALISED : WORD := 16#8F02;

    (* format limits *)
    TSF_UVARINT3_MAX : DINT := 2097151;
    TSF_MAX_DATA_SPACE : DINT := 2097142;
    TSF_ZSTR_MAX : DINT := 63;
    TSF_MAX_TIME_BLOCK_SIZE : USINT := 128;
    (* automatic time block size (TimeBlockSize = 0): 32 below 3 KB usable size, 64 below 8 KB,
       128 from 8 KB *)
    TSF_AUTO_64_FROM : DINT := 3072;
    TSF_AUTO_128_FROM : DINT := 8192;

    (* aligned writer: most columns of one device (changeable; fixes the size of TSF_AlignedWriter) *)
    TSF_MAX_COLUMNS : USINT := 16;
    (* default weights of the time area and of the value areas by type (BOOLEAN, INT32, INT64,
       FLOAT, DOUBLE) *)
    TSF_DEFAULT_TIME_WEIGHT : USINT := 12;
    TSF_WEIGHT_BOOLEAN : USINT := 4;
    TSF_WEIGHT_INT32 : USINT := 12;
    TSF_WEIGHT_INT64 : USINT := 18;
    TSF_WEIGHT_FLOAT : USINT := 8;
    TSF_WEIGHT_DOUBLE : USINT := 8;
END_VAR
