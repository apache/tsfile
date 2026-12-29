<!--

    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

        http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

-->

# TsFile reference writer for the PLC library

Java model of the Structured Text writer in `../codesys` and `../siemens`: it writes the same
write-only TsFile subset with the same fixed-block rules, and it produces the expected results the
PLC test programs compare against. It has no runtime dependencies; the tests use the regular
`tsfile` module to read every written file back.

Build and test (from the repository root; the module needs the Java modules):

    ./mvnw verify -P with-java,with-st -pl st/reference-writer -am

What the tests check:

- `GoldenFileTest`: the messages for the format examples equal `src/test/resources/golden/*.tsfile`
  byte for byte.
- `ReaderCompatibilityTest` and the other tests: every written file is read back exactly by the
  standard readers; sizing predictions are never too small.
- `StVectorsTest`: runs the PLC test cases through the model (`StModel`, `StPatterns`) and
  requires `../codesys/test/TSF_TestVectors.st` and `../siemens/test/TSF_TestVectors.db` to be up
  to date. It also writes each expected message to `target/st-vectors/` for byte comparisons with
  a dump from a PLC.

Regenerating after an intended change (then commit the changed files):

    ./mvnw test -P with-java,with-st -pl st/reference-writer -am -Dtest=StVectorsTest -Dst.vectors.update=true -Dsurefire.failIfNoSpecifiedTests=false
    ./mvnw test -P with-java,with-st -pl st/reference-writer -am -Dtest=GoldenFileTest -Dgolden.update=true -Dsurefire.failIfNoSpecifiedTests=false
