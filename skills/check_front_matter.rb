# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

require "yaml"

%w[tsfile tsfile-cli].each do |name|
  path = File.join(__dir__, name, "SKILL.md")
  abort "#{path} is missing" unless File.file?(path)

  lines = File.readlines(path, encoding: "UTF-8", chomp: true)
  opening = lines.shift
  closing = lines.index("---")
  unless opening == "---" && closing
    abort "#{path} must start with YAML front matter between two --- lines"
  end

  begin
    fields = YAML.safe_load(lines.take(closing).join("\n"))
  rescue Psych::Exception => error
    abort "#{path} has invalid YAML (#{error.message})"
  end

  abort "#{path} must contain a YAML mapping" unless fields.is_a?(Hash)
  abort "#{path} must declare the name #{name}" unless fields["name"] == name

  description = fields["description"]
  unless description.is_a?(String) && !description.strip.empty?
    abort "#{path} must have a nonempty string description"
  end
end
