# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


"""Run with the generated Python package on PYTHONPATH and its requirements installed."""

import unittest

from pydantic import ValidationError

from solr.models.node_roles_response import NodeRolesResponse


class NodeRolesResponseTest(unittest.TestCase):
    def test_empty_role_from_older_servers(self):
        data = {"on": ["n1", "n2"], "off": []}
        for value in ([], {}):
            with self.subTest(value=value):
                roles = {"data": data, "future-role": value}
                response = NodeRolesResponse.from_dict({"node-roles": roles})
                expected = {"data": data, "future-role": {}}
                self.assertEqual(expected, response.node_roles)
                self.assertEqual(expected, response.to_dict()["node-roles"])
                self.assertIs(roles["future-role"], value)

    def test_malformed_roles_are_not_normalized(self):
        for roles in ([], {"data": None}, {"data": ["n1"]}, {"data": {"on": {}}}):
            with self.subTest(roles=roles), self.assertRaises(ValidationError):
                NodeRolesResponse.from_dict({"node-roles": roles})


if __name__ == "__main__":
    unittest.main()
