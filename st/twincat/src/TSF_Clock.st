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
(* TsFile PLC writer, TwinCAT 3: current time for timestamps. Replaces the
   Codesys TSF_NowMs. Needs the library Tc2_System. F_GetSystemTime returns the operating system
   time in 100 ns since 1601-01-01 UTC; 1601 to 1970 is 11,644,473,600,000 ms. *)
FUNCTION TSF_NowMs : LINT
TSF_NowMs := ULINT_TO_LINT(F_GetSystemTime() / 10000) - 11644473600000;
END_FUNCTION
