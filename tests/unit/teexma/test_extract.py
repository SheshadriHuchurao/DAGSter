"""Unit tests for the TEEXMA extraction logic."""

# pylint: disable=protected-access

import gzip
import json
import logging
import pathlib
from typing import Any
from unittest import mock

import pytest

from sharkninja.teexma import _api, _constants, _extract

_LOGGER = logging.getLogger(__name__)
_CONF = 3859
_NON_CONF = 3860
_DQTP_CONF = 120412

_TAGS = (
    [*_constants.CONFIDENTIALITY_TAGS]
    + [tag for _, tag, _ in _constants.PARENT_LINKS]
    + [tag for _, tag, _ in _constants.CHILD_LIST_LINKS]
)
_TAG_IDS = {tag: 1000 + index for index, tag in enumerate(_TAGS)}
# The object type that owns each tagged attribute, as in TEEXMA.
_TAG_OWNERS = {
    **_constants.CONFIDENTIALITY_TAGS,
    **{tag: child for child, tag, _ in _constants.PARENT_LINKS},
    **{tag: parent for parent, tag, _ in _constants.CHILD_LIST_LINKS},
}
_DATA_ATTRIBUTE_BASE = 100_000
_ATTRIBUTES: list[dict[str, Any]] = (
    (
        [
            {
                "id": attribute_id,
                "idObjectType": _TAG_OWNERS[tag],
                "dataType": 122,
                "name": tag,
                "tags": [tag],
            }
            for tag, attribute_id in _TAG_IDS.items()
        ]
        + [
            {
                "id": _DATA_ATTRIBUTE_BASE + type_id,
                "idObjectType": type_id,
                "dataType": 3,
                "name": "Name",
                "tags": [],
            }
            for type_id in _constants.OBJECT_TYPE_IDS
            if type_id != 20
        ]
    )
    + [
        {
            "id": 1,
            "idObjectType": 20,
            "dataType": 13,
            "name": "General",
            "tags": [],
        },
        {
            "id": 2,
            "idObjectType": 20,
            "dataType": 110,
            "name": "E-Mail",
            "tags": [],
        },
        {
            "id": 3,
            "idObjectType": 20,
            "dataType": 3,
            "name": "Requester Phone",
            "tags": [],
        },
        {
            "id": 4,
            "idObjectType": 20,
            "dataType": 3,
            "name": "Build",
            "tags": [],
        },
        {
            "id": 5,
            "idObjectType": 20,
            "dataType": 9,
            "name": "History",
            "tags": [],
        },
        {
            "id": 6,
            "idObjectType": 20,
            "dataType": 3,
            "name": "History - Type",
            "tags": [],
        },
        {
            "id": 7,
            "idObjectType": 20,
            "dataType": 6,
            "name": "Users & Load",
            "idTableType": 20,
            "tags": [],
        },
    ]
    + [
        {
            "id": attribute_id,
            "idObjectType": child_type,
            "dataType": 122,
            "name": "Untagged parent link",
            "tags": [],
        }
        for child_type, attribute_id, _ in _constants.UNTAGGED_PARENT_LINKS
    ]
)
_GRR_PROTOCOL_REQUEST = _constants.UNTAGGED_PARENT_LINKS[0][1]
_ENUM_VALUES = [
    {
        "id": _CONF,
        "name": "Confidential",
        "idObjectTypeName": "Test Requests - Confidentiality",
    },
    {
        "id": _NON_CONF,
        "name": "Non-Confidential",
        "idObjectTypeName": "Test Requests - Confidentiality",
    },
    {
        "id": _DQTP_CONF,
        "name": "Confidential",
        "idObjectTypeName": "DQTP Projects - Confidentiality",
    },
]


def _value(obj: int, tag: str, linked: list[int]) -> dict[str, Any]:
    return {"idObject": obj, "idAttribute": _TAG_IDS[tag], "linkedIds": linked}


def _objects(*pairs: tuple[int, int]) -> list[dict[str, Any]]:
    return [{"id": i, "idObjectType": t} for i, t in pairs]


class TestDataAttributeIds:
    """data_attribute_ids excludes layout and personal-data attributes."""

    def test_skips_companies_contact_fields_only(self) -> None:
        """data_attribute_ids drops the Companies contact fields.

        It keeps Comment on other object types.
        """
        attributes = [
            {"id": 1, "idObjectType": 31, "dataType": 3, "name": "Comment"},
            {"id": 2, "idObjectType": 31, "dataType": 3, "name": "Website"},
            {"id": 3, "idObjectType": 31, "dataType": 3, "name": "Address"},
            {"id": 6, "idObjectType": 31, "dataType": 3, "name": "Contacts"},
            {"id": 4, "idObjectType": 31, "dataType": 3, "name": "Name"},
            {"id": 5, "idObjectType": 20, "dataType": 3, "name": "Comment"},
        ]
        assert _extract.data_attribute_ids(attributes, 31) == [4]
        assert _extract.data_attribute_ids(attributes, 20) == [5]

    def test_keeps_only_data_attributes(self) -> None:
        """data_attribute_ids skips layout, e-mail, phone, History, and
        Users & Load fields.

        It keeps History - Type, which holds no names.
        """
        assert _extract.data_attribute_ids(_ATTRIBUTES, 20) == [
            _TAG_IDS["TRConfidentiality"],
            _TAG_IDS["attTstrDQTPProject"],
            4,
            6,
        ]


class TestMergeValues:
    """merge_values combines repeated association values into one row."""

    def test_unions_linked_ids(self) -> None:
        """merge_values combines the linked ids of repeated values."""
        merged = _extract.merge_values(
            [
                {"idObject": 1, "idAttribute": 9, "linkedIds": [3, 2]},
                {"idObject": 1, "idAttribute": 9, "linkedIds": [2, 4]},
            ]
        )
        assert merged == [
            {"idObject": 1, "idAttribute": 9, "linkedIds": [2, 3, 4]}
        ]


class TestConfidentialObjectIds:
    """The filter excludes confidential trees.

    It also excludes the trees below unreadable parents.
    """

    def test_excludes_tree_below_confidential_records(self) -> None:
        """The filter excludes the confidential request and its children.

        It also excludes the grandchildren of the request.
        """
        objects = _objects(
            (1, 5227),
            (100, 20),
            (101, 20),
            (200, 21),
            (201, 21),
            (300, 70),
            (400, 5242),
        )
        values = [
            _value(1, "attDqtpConfidentiality", [_DQTP_CONF]),
            _value(100, "TRConfidentiality", [_CONF]),
            _value(101, "TRConfidentiality", [_NON_CONF]),
            _value(200, "LRTestRequest", [100]),
            _value(201, "LRTestRequest", [101]),
            _value(300, "TestsLabRequest", [200]),
            _value(400, "attKpiDQTPProject", [1]),
        ]
        excluded = _extract.confidential_object_ids(
            _ATTRIBUTES, _ENUM_VALUES, objects, values
        )
        assert excluded == {1, 100, 200, 300, 400}

    def test_excludes_records_below_a_confidential_dqtp(self) -> None:
        """RPN, Log Events and GRR Requests follow their DQTP or request."""
        objects = _objects(
            (1, 5227),
            (2, 5227),
            (10, 5236),
            (11, 5236),
            (20, 5254),
            (30, 5238),
            (40, 5257),
            (41, 5257),
        )
        values = [
            _value(1, "attDqtpConfidentiality", [_DQTP_CONF]),
            _value(10, "attPrtrDQTPProject", [1]),
            _value(11, "attPrtrDQTPProject", [2]),
            _value(20, "attRPNDQTPProjects", [1]),
            _value(30, "attLgevProtocolRequest", [10]),
            _value(10, "attPrtrGRRRequests", [40]),
            _value(11, "attPrtrGRRRequests", [41]),
        ]
        excluded = _extract.confidential_object_ids(
            _ATTRIBUTES, _ENUM_VALUES, objects, values
        )
        assert excluded == {1, 10, 20, 30, 40}

    def test_excludes_tree_below_an_unreadable_parent(self) -> None:
        """The filter excludes an unreadable-parent record and its tree.

        It keeps a record with no parent link or with a readable parent.
        """
        objects = _objects(
            (1, 5227),
            (100, 20),
            (200, 21),
            (300, 70),
            (400, 5242),
            (401, 5242),
            (402, 5242),
        )
        values = [
            _value(100, "attTstrDQTPProject", [999]),
            _value(200, "LRTestRequest", [100]),
            _value(300, "TestsLabRequest", [200]),
            _value(400, "attKpiDQTPProject", [999]),
            _value(401, "attKpiDQTPProject", [1]),
        ]
        excluded = _extract.confidential_object_ids(
            _ATTRIBUTES, _ENUM_VALUES, objects, values
        )
        assert excluded == {100, 200, 300, 400}

    def test_excludes_grr_below_a_hidden_or_confidential_protocol_request(
        self,
    ) -> None:
        """A GRR Request follows the Protocol Request in its own untagged field.

        This holds when the Protocol Request is hidden and its GRR list is unknown.
        """
        objects = _objects(
            (1, 5227),
            (10, 5236),
            (11, 5236),
            (40, 5257),
            (41, 5257),
            (42, 5257),
        )
        values = [
            _value(1, "attDqtpConfidentiality", [_DQTP_CONF]),
            _value(10, "attPrtrDQTPProject", [1]),
            {
                "idObject": 40,
                "idAttribute": _GRR_PROTOCOL_REQUEST,
                "linkedIds": [10],
            },
            {
                "idObject": 41,
                "idAttribute": _GRR_PROTOCOL_REQUEST,
                "linkedIds": [999],
            },
            {
                "idObject": 42,
                "idAttribute": _GRR_PROTOCOL_REQUEST,
                "linkedIds": [11],
            },
        ]
        excluded = _extract.confidential_object_ids(
            _ATTRIBUTES, _ENUM_VALUES, objects, values
        )
        assert excluded == {1, 10, 40, 41}

    def test_missing_untagged_parent_link_stops_the_run(self) -> None:
        """A missing untagged parent link attribute fails closed."""
        attributes = [
            a for a in _ATTRIBUTES if a["id"] != _GRR_PROTOCOL_REQUEST
        ]
        with pytest.raises(_api.TeexmaError, match=str(_GRR_PROTOCOL_REQUEST)):
            _extract.confidential_object_ids(attributes, _ENUM_VALUES, [], [])

    def test_tag_on_two_link_attributes_stops_the_run(self) -> None:
        """A required tag on two link attributes fails closed.

        The filter would read only one of them and could miss confidential records.
        """
        copy = next(a for a in _ATTRIBUTES if "TRConfidentiality" in a["tags"])
        attributes = [*_ATTRIBUTES, {**copy, "id": 99_999}]
        with pytest.raises(_api.TeexmaError, match="TRConfidentiality"):
            _extract.confidential_object_ids(attributes, _ENUM_VALUES, [], [])

    def test_link_tag_on_another_object_type_stops_the_run(self) -> None:
        """A parent-link tag moved to a field of another object type fails closed.

        The filter checks the child type, so it would skip those links silently.
        """
        attributes = [
            {**a, "idObjectType": 70} if "LRTestRequest" in a["tags"] else a
            for a in _ATTRIBUTES
        ]
        with pytest.raises(_api.TeexmaError, match="LRTestRequest"):
            _extract.confidential_object_ids(attributes, _ENUM_VALUES, [], [])

    def test_confidentiality_tag_on_another_object_type_stops_the_run(
        self,
    ) -> None:
        """A confidentiality tag moved to a field of another object type fails closed.

        Test Requests would then lose their flag and pass the filter.
        """
        attributes = [
            (
                {**a, "idObjectType": 21}
                if "TRConfidentiality" in a["tags"]
                else a
            )
            for a in _ATTRIBUTES
        ]
        with pytest.raises(_api.TeexmaError, match="TRConfidentiality"):
            _extract.confidential_object_ids(attributes, _ENUM_VALUES, [], [])

    def test_missing_tag_stops_the_run(self) -> None:
        """A missing confidentiality tag fails closed."""
        attributes = [
            a for a in _ATTRIBUTES if "TRConfidentiality" not in a["tags"]
        ]
        with pytest.raises(_api.TeexmaError, match="TRConfidentiality"):
            _extract.confidential_object_ids(attributes, _ENUM_VALUES, [], [])

    @pytest.mark.parametrize("data_type", [13, 3])
    def test_tag_on_a_non_link_attribute_stops_the_run(
        self, data_type: int
    ) -> None:
        """A confidentiality tag on a layout or text attribute fails closed.

        The filter reads only linked ids, so it would miss confidential records.
        """
        attributes = [
            (
                {**a, "dataType": data_type}
                if "TRConfidentiality" in a["tags"]
                else a
            )
            for a in _ATTRIBUTES
        ]
        with pytest.raises(_api.TeexmaError, match="TRConfidentiality"):
            _extract.confidential_object_ids(attributes, _ENUM_VALUES, [], [])

    def test_changed_confidential_values_stop_the_run(self) -> None:
        """Unknown confidential pick-list values fail closed."""
        with pytest.raises(_api.TeexmaError, match="Confidential"):
            _extract.confidential_object_ids(
                _ATTRIBUTES, _ENUM_VALUES[:2], [], []
            )


class TestDropValuesOfUnlistedObjects:
    """Values of objects that the API did not list never reach the files."""

    def test_keeps_values_of_listed_objects_only(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Values of listed objects stay. Other values go, with a warning.

        A value without an object id counts as unlisted.
        """
        objects = _objects((1, 5227), (2, 20))
        values = [
            {"idObject": 1, "idAttribute": 5, "value": "a"},
            {"idObject": 2, "idAttribute": 5, "linkedIds": [1]},
            {"idObject": 999, "idAttribute": 33_506, "linkedIds": [1, 2]},
            {"idObject": 999, "idAttribute": 33_507, "linkedIds": [2]},
            {"idObject": 998, "idAttribute": 33_506, "linkedIds": [1]},
            {"idAttribute": 5, "value": "no object id"},
        ]
        with caplog.at_level(logging.WARNING):
            kept, unlisted = _extract.drop_values_of_unlisted_objects(
                values, objects, _LOGGER
            )
        assert kept == values[:2]
        assert unlisted == {998, 999}
        assert (
            "Dropped 4 values of 3 objects that the API did not list: "
            "[998, 999, None]" in caplog.text
        )

    def test_logs_nothing_when_every_object_is_listed(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A snapshot without unlisted objects passes unchanged and silently."""
        objects = _objects((1, 5227))
        values = [{"idObject": 1, "idAttribute": 5, "value": "a"}]
        with caplog.at_level(logging.WARNING):
            kept, unlisted = _extract.drop_values_of_unlisted_objects(
                values, objects, _LOGGER
            )
        assert kept == values
        assert not unlisted
        assert not caplog.records


class TestRemoveExcludedValues:
    """Kept records lose their links to excluded records."""

    def test_strips_excluded_ids_and_drops_empty_links(self) -> None:
        """The filter removes excluded ids from the links of kept records."""
        values = [
            {"idObject": 1, "idAttribute": 5, "linkedIds": [100, 101]},
            {"idObject": 2, "idAttribute": 5, "linkedIds": [100]},
            {"idObject": 100, "idAttribute": 5, "value": "x"},
            {"idObject": 3, "idAttribute": 6, "value": "P1"},
        ]
        kept = _extract.remove_excluded_values(values, {100})
        assert kept == [
            {"idObject": 1, "idAttribute": 5, "linkedIds": [101]},
            {"idObject": 3, "idAttribute": 6, "value": "P1"},
        ]


class TestWriteJsonLines:
    """write_json_lines writes records as gzipped JSON lines."""

    def test_round_trip(self, tmp_path: pathlib.Path) -> None:
        """Serialization preserves each record unchanged."""
        records: list[dict[str, Any]] = [
            {"id": 1, "name": "Prüfung"},
            {"id": 2},
        ]
        _extract.write_json_lines(tmp_path / "objects", records)
        files = sorted((tmp_path / "objects").glob("*.json.gz"))
        assert len(files) == 1
        with gzip.open(files[0], "rt", encoding="utf-8") as file:
            assert [json.loads(line) for line in file] == records


class TestExtractAll:
    """``extract_all`` writes nothing unless every data set is present."""

    def _client(self) -> mock.MagicMock:
        client = mock.MagicMock(spec=_api.Client)
        client.list_objects_many.side_effect = lambda ids: [
            client.list_objects(i) for i in ids
        ]
        client.get_list.side_effect = lambda url: {
            _constants.ATTRIBUTES_ENDPOINT: _ATTRIBUTES,
            _constants.OBJECT_TYPES_ENDPOINT: [
                {
                    "id": 96,
                    "type": _constants.ENUMERATION_TYPE,
                    "name": "Test Requests - Confidentiality",
                }
            ],
        }.get(url, [{"id": 1}])
        client.list_objects.side_effect = lambda type_id: [
            {"id": type_id * 10, "idObjectType": type_id}
        ]
        # The API returns values only for the requested attributes.
        # The fake does the same.
        client.read_values.side_effect = lambda ids, attrs: iter(
            [
                {"idObject": i, "idAttribute": a, "value": "P1"}
                for i in ids[:1]
                for a in attrs[:1]
            ]
        )
        return client

    def test_no_attributes_give_no_values(self) -> None:
        """The fake API returns nothing when no attribute is requested."""
        assert not list(self._client().read_values([1], []))

    def test_raises_when_a_type_has_no_records(
        self, tmp_path: pathlib.Path
    ) -> None:
        """extract_all stops before it writes when a type has no records."""
        client = self._client()
        client.list_objects.side_effect = lambda type_id: [
            {"id": 1, "isFolder": True}
        ]
        with pytest.raises(_api.TeexmaError, match="no"):
            _extract.extract_all(client, tmp_path / "out", _LOGGER)
        assert not (tmp_path / "out").exists()

    def test_raises_when_a_record_has_another_type(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A record without the requested type stops the run.

        The filter checks record types, so such a record would skip it.
        """
        client = self._client()
        client.list_objects.side_effect = lambda type_id: [
            {"id": type_id * 10}
        ]
        with pytest.raises(_api.TeexmaError, match="without the type"):
            _extract.extract_all(client, tmp_path / "out", _LOGGER)
        assert not (tmp_path / "out").exists()

    def test_raises_when_a_type_has_records_but_no_values(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Records without values make extract_all stop before it writes."""
        client = self._client()
        client.read_values.side_effect = lambda ids, attrs: iter([])
        with pytest.raises(_api.TeexmaError, match="no records or values"):
            _extract.extract_all(client, tmp_path / "out", _LOGGER)
        assert not (tmp_path / "out").exists()

    def test_raises_when_metadata_is_empty(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Empty metadata stops the run."""
        client = self._client()
        client.get_list.side_effect = lambda url: []
        with pytest.raises(_api.TeexmaError, match="no object_types"):
            _extract.extract_all(client, tmp_path / "out", _LOGGER)

    def test_writes_every_data_set_and_manifest(
        self, tmp_path: pathlib.Path
    ) -> None:
        """extract_all writes files for every data set.

        The manifest records the row count of each data set.
        """
        with mock.patch.object(
            _extract, "confidential_object_ids", return_value=set()
        ):
            counts = _extract.extract_all(self._client(), tmp_path, _LOGGER)
        assert set(counts) == set(_constants.DATA_SETS)
        manifest = json.loads(
            (tmp_path / _constants.MANIFEST_FILE).read_text()
        )
        assert manifest == counts
        assert counts[_constants.OBJECTS] == len(_constants.OBJECT_TYPE_IDS)

    def test_drops_values_of_objects_the_api_did_not_list(
        self, tmp_path: pathlib.Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The run drops an unlisted object's value row, so the row cannot skip the filter."""
        client = self._client()
        listed_values = client.read_values.side_effect
        unlisted = {"idObject": 999, "idAttribute": 33_506, "linkedIds": [1]}
        # The fake adds an unlisted value to every type because this rule
        # applies beyond DQTP Projects.
        client.read_values.side_effect = lambda ids, attrs: iter(
            [*listed_values(ids, attrs), unlisted]
        )
        with mock.patch.object(
            _extract, "confidential_object_ids", return_value=set()
        ), caplog.at_level(logging.WARNING):
            counts = _extract.extract_all(client, tmp_path, _LOGGER)
        written = _read_data_set(tmp_path, _constants.ATTRIBUTE_VALUES)
        assert written
        assert len(written) == counts[_constants.ATTRIBUTE_VALUES]
        assert 999 not in {value["idObject"] for value in written}
        warnings = [
            record.getMessage()
            for record in caplog.records
            if record.levelno == logging.WARNING
        ]
        assert warnings == [
            "Dropped 1 values of 1 objects that the API did not list: [999]"
        ] * len(_constants.OBJECT_TYPE_IDS)

    def test_strips_hidden_ids_after_the_filter_read_them(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A hidden id leaves every link list, after the filter saw the raw lists.

        A row that holds only hidden ids goes too.
        """
        client = self._client()
        listed_values = client.read_values.side_effect
        hidden = 999
        extra = {
            510: [
                {
                    "idObject": 510,
                    "idAttribute": 20_001,
                    "linkedIds": [hidden, 52_270],
                },
                {
                    "idObject": 510,
                    "idAttribute": 20_002,
                    "linkedIds": [hidden],
                },
            ]
        }
        client.read_values.side_effect = lambda ids, attrs: iter(
            [
                *listed_values(ids, attrs),
                {"idObject": hidden, "idAttribute": 33_506, "linkedIds": [1]},
                *(row for i in ids for row in extra.get(i, [])),
            ]
        )
        seen: list[list[dict[str, Any]]] = []

        def fake_filter(
            _attributes: Any, _enums: Any, _objects: Any, values: Any
        ) -> set[int]:
            seen.append([dict(v) for v in values])
            return set()

        with mock.patch.object(
            _extract, "confidential_object_ids", side_effect=fake_filter
        ):
            _extract.extract_all(client, tmp_path, _LOGGER)
        raw = [v for v in seen[0] if v["idAttribute"] in (20_001, 20_002)]
        assert [v["linkedIds"] for v in raw] == [[hidden, 52_270], [hidden]]
        written = [
            v
            for v in _read_data_set(tmp_path, _constants.ATTRIBUTE_VALUES)
            if v["idObject"] == 510 and v["idAttribute"] in (20_001, 20_002)
        ]
        assert [(v["idAttribute"], v["linkedIds"]) for v in written] == [
            (20_001, [52_270])
        ]

    def test_keeps_an_object_that_a_later_type_lists(
        self, tmp_path: pathlib.Path
    ) -> None:
        """An object listed by a later type is not hidden.

        The run drops its early value copy. Its own value and links to it stay.
        """
        type_ids = list(_constants.OBJECT_TYPE_IDS)
        first_id, later_id = type_ids[0] * 10, type_ids[-1] * 10
        client = self._client()
        listed_values = client.read_values.side_effect
        early_rows = [
            {"idObject": later_id, "idAttribute": 20_002, "value": "early"},
            {
                "idObject": first_id,
                "idAttribute": 20_001,
                "linkedIds": [later_id],
            },
        ]
        client.read_values.side_effect = lambda ids, attrs: iter(
            [
                *listed_values(ids, attrs),
                *(early_rows if ids == [first_id] else []),
            ]
        )
        with mock.patch.object(
            _extract, "confidential_object_ids", return_value=set()
        ):
            _extract.extract_all(client, tmp_path, _LOGGER)
        written = _read_data_set(tmp_path, _constants.ATTRIBUTE_VALUES)
        assert not [v for v in written if v["idAttribute"] == 20_002]
        links = [v for v in written if v["idAttribute"] == 20_001]
        assert [v["linkedIds"] for v in links] == [[later_id]]
        assert any(
            v["idObject"] == later_id and v.get("value") == "P1"
            for v in written
        )

    def test_stops_when_a_type_returns_only_unlisted_values(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Unlisted values do not hide that a type has no values of its own."""
        client = self._client()
        listed_values = client.read_values.side_effect
        unlisted = {"idObject": 999, "idAttribute": 33_506, "linkedIds": [1]}
        dqtp_ids = [5227 * 10]
        client.read_values.side_effect = lambda ids, attrs: (
            iter([unlisted]) if ids == dqtp_ids else listed_values(ids, attrs)
        )
        with pytest.raises(
            _api.TeexmaError, match="no records or values for DQTP Projects"
        ):
            _extract.extract_all(client, tmp_path / "out", _LOGGER)
        assert not (tmp_path / "out").exists()

    def test_real_filter_drops_confidential_records_and_links(
        self, tmp_path: pathlib.Path
    ) -> None:
        """extract_all does not write a confidential DQTP or its children.

        Kept records lose their links to them.
        """
        objects = {t: [100_000 + t] for t in _constants.OBJECT_TYPE_IDS}
        objects.update({5227: [1, 2], 20: [10, 11], 5242: [20]})
        library = 100_051
        values: dict[tuple[int, int], dict[str, Any]] = {
            (o, _DATA_ATTRIBUTE_BASE + t): {"value": "x"}
            for t, ids in objects.items()
            for o in ids
        }
        values.update(
            {
                (1, _TAG_IDS["attDqtpConfidentiality"]): {
                    "linkedIds": [_DQTP_CONF]
                },
                (10, _TAG_IDS["attTstrDQTPProject"]): {"linkedIds": [1]},
                (11, _TAG_IDS["attTstrDQTPProject"]): {"linkedIds": [2]},
                (20, _TAG_IDS["attKpiDQTPProject"]): {"linkedIds": [1]},
                (library, _DATA_ATTRIBUTE_BASE + 51): {"linkedIds": [1, 2]},
            }
        )
        enum_lists = {
            96: [
                {"id": _CONF, "name": "Confidential"},
                {"id": _NON_CONF, "name": "Non-Confidential"},
            ],
            97: [{"id": _DQTP_CONF, "name": "Confidential"}],
        }
        client = mock.MagicMock(spec=_api.Client)
        client.get_list.side_effect = lambda url: {
            _constants.ATTRIBUTES_ENDPOINT: _ATTRIBUTES,
            _constants.OBJECT_TYPES_ENDPOINT: [
                {
                    "id": 96,
                    "type": _constants.ENUMERATION_TYPE,
                    "name": "Test Requests - Confidentiality",
                },
                {
                    "id": 97,
                    "type": _constants.ENUMERATION_TYPE,
                    "name": "DQTP Projects - Confidentiality",
                },
            ],
        }.get(url, [{"id": 1}])
        client.list_objects.side_effect = lambda type_id: [
            {"id": i, "idObjectType": type_id}
            for i in objects.get(type_id, [])
        ]
        client.list_objects_many.side_effect = lambda ids: [
            enum_lists[i] for i in ids
        ]
        client.read_values.side_effect = lambda ids, attrs: iter(
            [
                {"idObject": o, "idAttribute": a, **values[(o, a)]}
                for o in ids
                for a in attrs
                if (o, a) in values
            ]
        )

        _extract.extract_all(client, tmp_path, _LOGGER)

        written = {
            data_set: [
                json.loads(line)
                for file in sorted((tmp_path / data_set).glob("*.json.gz"))
                for line in gzip.open(file, "rt", encoding="utf-8")
            ]
            for data_set in (_constants.OBJECTS, _constants.ATTRIBUTE_VALUES)
        }
        object_ids = {o["id"] for o in written[_constants.OBJECTS]}
        assert not object_ids & {1, 10, 20}
        assert {2, 11, library} <= object_ids
        assert not {
            v["idObject"] for v in written[_constants.ATTRIBUTE_VALUES]
        } & {1, 10, 20}
        library_links = [
            v["linkedIds"]
            for v in written[_constants.ATTRIBUTE_VALUES]
            if v["idObject"] == library
        ]
        assert library_links == [[2]]


class TestConfidentialFilter:
    """The confidential filter always runs; no setting turns it off."""

    def test_extract_always_drops_confidential_records(
        self, tmp_path: pathlib.Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The filter runs on every extract.

        extract_all logs how many records the filter drops.
        """
        with mock.patch.object(
            _extract, "confidential_object_ids", return_value={200}
        ) as filter_, caplog.at_level(logging.INFO):
            counts = _extract.extract_all(
                TestExtractAll()._client(), tmp_path, _LOGGER
            )
        filter_.assert_called_once()
        assert (
            counts[_constants.OBJECTS] == len(_constants.OBJECT_TYPE_IDS) - 1
        )
        assert "Confidential filter dropped 1 records" in caplog.text


class TestAllowEmptyTypes:
    """Only allow-listed object types may return no records."""

    def _client(self, empty_type: int) -> mock.MagicMock:
        client = TestExtractAll()._client()
        client.list_objects.side_effect = lambda type_id: (
            []
            if type_id == empty_type
            else [{"id": type_id * 10, "idObjectType": type_id}]
        )
        return client

    def test_allowed_type_can_be_empty(self, tmp_path: pathlib.Path) -> None:
        """An empty allow-listed type loads as empty."""
        empty_type = 5261
        with mock.patch.object(
            _extract, "confidential_object_ids", return_value=set()
        ), mock.patch.object(
            _constants, "ALLOW_EMPTY_TYPE_IDS", frozenset({empty_type})
        ):
            counts = _extract.extract_all(
                self._client(empty_type), tmp_path, _LOGGER
            )
        assert (
            counts[_constants.OBJECTS] == len(_constants.OBJECT_TYPE_IDS) - 1
        )

    def test_core_type_cannot_be_empty(self, tmp_path: pathlib.Path) -> None:
        """An empty core type stops the run."""
        with pytest.raises(_api.TeexmaError, match="Tests"):
            _extract.extract_all(self._client(70), tmp_path / "out", _LOGGER)


def _read_data_set(
    output_dir: pathlib.Path, data_set: str
) -> list[dict[str, Any]]:
    """The records that ``extract_all`` wrote for one data set."""
    return [
        json.loads(line)
        for file in sorted((output_dir / data_set).glob("*.json.gz"))
        for line in gzip.open(file, "rt", encoding="utf-8")
    ]
