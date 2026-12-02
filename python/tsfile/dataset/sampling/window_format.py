# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Timer multi-token training arrays and masks for a decoded FLOAT window."""

import numpy as np


class WindowFormat:
    def _window_layout(self, length: int) -> tuple[int, int, bool]:
        if length < self.input_token_len + 1:
            raise ValueError(
                f"Series length {length} is less than input token length "
                f"{self.input_token_len + 1}"
            )
        tail = self.max_output_token_len + self.num_mtp * self.input_token_len
        if length < tail:
            return 1, length, True
        tokens = min((length - tail) // self.input_token_len, self.token_num)
        return tokens, tokens * self.input_token_len + tail, False

    def _window_options(self, length: int) -> tuple[int, int]:
        _, width, short = self._window_layout(length)
        return (1 if short else length - width + 1), width

    def _windows_from_values(self, length, start, values):
        max_input_tokens, width, short = self._window_layout(length)
        if len(values) != width or not 0 <= start <= length - width:
            raise ValueError("Window outside the series")
        if short:
            seq_x = values[: self.input_token_len]
            seq_y = values[self.input_token_len :]
            loss_mask = np.ones(self.token_num, dtype=np.int32)
            loss_mask[1:] = 0
            mask_y = np.ones(self.max_output_token_len, dtype=np.int32)
            mask_y[len(seq_y) :] = 0
            seq_y = np.pad(
                seq_y,
                (
                    0,
                    self.max_output_token_len
                    + self.num_mtp * self.input_token_len
                    - len(seq_y),
                ),
                constant_values=0,
            )
            n_pad_tokens = self.token_num - 1
            seq_x = np.pad(
                seq_x, (0, n_pad_tokens * self.input_token_len), constant_values=0
            )
            seq_y = np.pad(
                seq_y, (0, n_pad_tokens * self.input_token_len), constant_values=0
            )
            return [(seq_x, seq_y, loss_mask, mask_y)]

        loss_mask = np.ones(self.token_num, dtype=np.int32)
        n_pad_tokens = self.token_num - max_input_tokens
        seq_x = values[: max_input_tokens * self.input_token_len]
        seq_y = values[self.input_token_len :]
        padding = n_pad_tokens * self.input_token_len
        if padding:
            seq_x = np.pad(seq_x, (0, padding), constant_values=0)
            seq_y = np.pad(seq_y, (0, padding), constant_values=0)
        else:
            # Keep independent writable training arrays when no padding is needed.
            seq_x = seq_x.copy()
            seq_y = seq_y.copy()
        loss_mask[max_input_tokens:] = 0
        mask_y = np.ones(self.max_output_token_len, dtype=np.int32)
        return [(seq_x, seq_y, loss_mask, mask_y)]
