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

"""PyTorch iterable producing formatted training batches."""

import numpy as np
from torch.utils.data import IterableDataset, get_worker_info

from .sampler import DirectorySampler


class IndexFreeBatches(IterableDataset):
    """An iterator yields fully assembled batches. Use DataLoader(batch_size=None)."""

    def __init__(
        self, config, batch_size, batches, seed=42, policy="ordinal", lookahead=1
    ):
        super().__init__()
        if lookahead < 1:
            raise ValueError("lookahead must be positive")
        self.lookahead = lookahead
        self.config, self.batch_size, self.batches, self.seed, self.policy = (
            config,
            batch_size,
            batches,
            seed,
            policy,
        )

    def __iter__(self):
        info = get_worker_info()
        worker, workers = (info.id, info.num_workers) if info else (0, 1)
        sampler = DirectorySampler(self.config, self.policy)
        try:
            indices = range(worker, self.batches, workers)
            for pos in range(0, len(indices), self.lookahead):
                ids = indices[pos : pos + self.lookahead]
                plan = sampler.plan_many(
                    (np.random.default_rng([self.seed, i]) for i in ids),
                    self.batch_size,
                )
                for j in range(len(ids)):
                    first = j * self.batch_size
                    windows = plan[first : first + self.batch_size]
                    order = (
                        "coalesced"
                        if self.policy in ("ordinal", "name_tree")
                        else "sequential"
                    )
                    values, _ = sampler.engine.values(windows, order, first=first)
                    yield [sampler.fmt.format(w, v) for w, v in zip(windows, values)]
        finally:
            sampler.close()
