# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.

import unittest

from kv_topology import create_groups, ready_nodes


class TopologyTest(unittest.TestCase):
    def test_bare_store_omits_groups_but_grouped_store_must_have_exact_groups(self):
        profiles = {
            "existing": {"stores": [{"store_id": 0, "groups": [{"group_id": 1}]}]},
            "joining": {"stores": [{"store_id": 2}]},
        }

        def wait(action, predicate, _description):
            actual = action()
            self.assertTrue(predicate(actual))
            wrong = {"stores": [{"store_id": actual["stores"][0]["store_id"],
                                  "groups": [{"group_id": 9}]}]}
            self.assertFalse(predicate(wrong))

        ready_nodes(("existing", "joining"), ((0,), (2,)), ((1,), ()),
                    lambda origin, _path: profiles[origin], wait)

    def test_groups_of_wired_nodes_are_created_without_an_election_driver(self):
        sent = []
        create_groups(("first", "second"), ((0,), (0, 3)), (0, 1),
                      lambda origin, path, body: sent.append((origin, path, body)))
        self.assertEqual([(origin, path) for origin, path, _ in sent], [
            ("first", "/stores/0/groups"), ("first", "/stores/0/groups"),
            ("second", "/stores/0/groups"), ("second", "/stores/0/groups"),
            ("second", "/stores/3/groups"), ("second", "/stores/3/groups")])
        self.assertEqual([body for _, _, body in sent[:2]], [
            {"group_id": 0, "replica_id": 1, "start_election": False},
            {"group_id": 1, "replica_id": 1, "start_election": False}])
        self.assertTrue(all(body["replica_id"] == 2 and body["start_election"] is False
                            for _, _, body in sent[2:]))
