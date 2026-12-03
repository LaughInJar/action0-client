import datetime
import unittest
from dataclasses import dataclass
from enum import Enum
from typing import Any
from typing import ClassVar

from action0.client import APIClient
from action0.client import APIError
from action0.client import JsonOperation
from action0.client import Operation
from action0.client import PayloadError
from action0.client import RequestOptions
from action0.client import reserved_field_names
from action0.client.fields import Location
from action0.client.fields import body
from action0.client.fields import form_field
from action0.client.fields import header
from action0.client.fields import json_body
from action0.client.fields import json_field
from action0.client.fields import multipart_field
from action0.client.fields import path_param
from action0.client.fields import query
from action0.client.operation import _joined
from action0.client.operation import _render_path
from action0.client.operation import _template_parts
from action0.client.testing import StubBackend
from action0.req import Method
from action0.req import MultipartBody
from action0.req import Part
from action0.req import Request
from action0.req import Response
from action0.req.body import BytesBody
from action0.url import Url


class Color(Enum):
    """An enum with string values, for serialization tests."""

    RED = "red"
    BLUE = "blue"


class SearchOperation(JsonOperation[Any]):
    """The workhorse example: a GET with query, header and path fields."""

    method = Method.GET
    path = "/shelves/{shelf}/items"

    shelf: str = path_param()
    q: str = query()
    page_size: int = query("pageSize", default=25)
    color: "Color | None" = query(default=None)
    locale: "str | None" = header("Accept-Language", default=None)


class DefinitionTestCase(unittest.TestCase):
    """
    tests for the class-creation behavior of
    :py:class:`action0.client.operation.Operation`
    """

    def test_subclasses_become_keyword_only_dataclasses(self) -> None:
        """
        Test that operations are dataclasses and reject positional
        arguments.
        """
        operation = SearchOperation(shelf="a", q="thing")
        self.assertEqual(operation.page_size, 25)
        with self.assertRaises(TypeError):
            SearchOperation("a", "thing")  # type: ignore[call-arg]  # ty: ignore[missing-argument, too-many-positional-arguments]

    def test_operations_compare_by_fields(self) -> None:
        """
        Test the generated dataclass equality.
        """
        self.assertEqual(
            SearchOperation(shelf="a", q="thing"), SearchOperation(shelf="a", q="thing")
        )
        self.assertNotEqual(
            SearchOperation(shelf="a", q="thing"), SearchOperation(shelf="b", q="thing")
        )

    def test_reserved_field_names_are_refused(self) -> None:
        """
        Test that a field named like a configuration attribute fails at
        class creation with a helpful message.
        """
        with self.assertRaisesRegex(TypeError, "path"):

            class Broken(JsonOperation[Any]):
                path: str = query()  # type: ignore[misc]  # ty: ignore[invalid-attribute-override]

    def test_every_name_of_the_base_classes_is_refused(self) -> None:
        """
        Test that no public attribute or method of the operation base
        classes can be shadowed by a field — with or without a default —
        and that the message shows the way out: a renamed field keeping
        the wire name.
        """
        for name in sorted(reserved_field_names()):
            for specifier in ("query()", "query(default=False)"):
                with self.subTest(name=name, specifier=specifier):
                    source = f"class Broken(JsonOperation[Any]):\n    {name}: bool = {specifier}\n"
                    expected = f'{name}_: ... = query\\(name="{name}"\\)'
                    with self.assertRaisesRegex(TypeError, expected):
                        exec(source, {"JsonOperation": JsonOperation, "Any": Any, "query": query})

    def test_renamed_field_keeps_the_wire_name(self) -> None:
        """
        Test the way out the message recommends: an API parameter called
        like a method is sent under its own name.
        """

        class Verify(JsonOperation[Any]):
            path = "/verify"
            check_: bool = query(name="check")
            load_: "str | None" = query(name="load", default=None)

        request = Verify(check_=True, load_="full").as_request("https://api.example.com")
        self.assertEqual(
            request.url.as_str(), "https://api.example.com/verify?check=true&load=full"
        )

    def test_the_reserved_names_are_a_closed_set(self) -> None:
        """
        Test the exact set of reserved names. It is pinned on purpose:
        every public name added to Operation or JsonOperation can break
        an existing operation that has a field of that name, and tools
        generating operations keep a list of these names. New
        per-operation settings belong in RequestOptions instead.
        """
        self.assertEqual(
            reserved_field_names(),
            frozenset(
                {
                    "method",
                    "path",
                    "accept",
                    "default_location",
                    "request_options",
                    "as_request",
                    "serialize_value",
                    "serialize_json_value",
                    "parse",
                    "check",
                    "load",
                    "load_json",
                }
            ),
        )

    def test_names_of_an_applications_base_class_are_not_reserved(self) -> None:
        """
        Test that only the library's own base classes reserve names: a
        field may still override a plain attribute of an application's
        intermediate base class.
        """

        class ApiOperation(JsonOperation[Any]):
            page_size = 25

        class ListItems(ApiOperation):
            path = "/items"
            page_size: int = query(default=50)

        self.assertEqual(ListItems().as_request().url.as_str(), "/items?page_size=50")

    def test_missing_path_param_field_is_refused(self) -> None:
        """
        Test that a template placeholder without a matching field fails.
        """
        with self.assertRaisesRegex(TypeError, "item_id"):

            class Broken(JsonOperation[Any]):
                path = "/items/{item_id}"

    def test_dangling_path_param_field_is_refused(self) -> None:
        """
        Test that a path_param field without a placeholder fails.
        """
        with self.assertRaisesRegex(TypeError, "item_id"):

            class Broken(JsonOperation[Any]):
                path = "/items"
                item_id: int = path_param()

    def test_exotic_placeholders_are_refused(self) -> None:
        """
        Test that positional and format-spec placeholders fail.
        """
        for template in ("/items/{}", "/items/{0}", "/items/{id:>5}", "/items/{id!r}"):
            with self.subTest(template=template):
                with self.assertRaises(TypeError):

                    class Broken(JsonOperation[Any]):
                        path = template

    def test_conflicting_bodies_are_refused(self) -> None:
        """
        Test that mixing body kinds fails at class creation.
        """
        with self.assertRaisesRegex(TypeError, "more than one request body"):

            class JsonAndRaw(JsonOperation[Any]):
                path = "/x"
                payload: dict = json_body()  # type: ignore[type-arg]
                raw: bytes = body()

        with self.assertRaisesRegex(TypeError, "more than one request body"):

            class FieldAndWhole(JsonOperation[Any]):
                path = "/x"
                name: str = json_field()
                payload: dict = json_body()  # type: ignore[type-arg]

        with self.assertRaisesRegex(TypeError, "more than one request body"):

            class TwoWholes(JsonOperation[Any]):
                path = "/x"
                one: dict = json_body()  # type: ignore[type-arg]
                two: dict = json_body()  # type: ignore[type-arg]

        with self.assertRaisesRegex(TypeError, "more than one request body"):

            class FormAndJson(JsonOperation[Any]):
                path = "/x"
                grant_type: str = form_field()
                name: str = json_field()

        with self.assertRaisesRegex(TypeError, "more than one request body"):

            class FormAndRaw(JsonOperation[Any]):
                path = "/x"
                grant_type: str = form_field()
                raw: bytes = body()

        with self.assertRaisesRegex(TypeError, "more than one request body"):

            class MultipartAndForm(JsonOperation[Any]):
                path = "/x"
                file: bytes = multipart_field()
                grant_type: str = form_field()

        with self.assertRaisesRegex(TypeError, "more than one request body"):

            class MultipartAndJson(JsonOperation[Any]):
                path = "/x"
                file: bytes = multipart_field()
                name: str = json_field()

        with self.assertRaisesRegex(TypeError, "more than one request body"):

            class MultipartAndRaw(JsonOperation[Any]):
                path = "/x"
                file: bytes = multipart_field()
                raw: bytes = body()

    def test_fields_are_inherited(self) -> None:
        """
        Test that an operation family base can contribute common fields.
        """

        class FamilyBase(JsonOperation[Any]):
            token: str = header("X-API-Key", repr=False)

        class Ping(FamilyBase):
            path = "/ping"
            q: "str | None" = query(default=None)

        request = Ping(token="t", q="x").as_request("https://api.example.com")
        self.assertEqual(request.headers["X-API-Key"], "t")
        self.assertEqual(request.url.query["q"], "x")


class AsRequestTestCase(unittest.TestCase):
    """
    tests for :py:meth:`action0.client.operation.Operation.as_request`
    """

    def test_full_url_assembly(self) -> None:
        """
        Test path template, query fields and base URL joining.
        """
        operation = SearchOperation(shelf="fiction", q="dune", page_size=50)
        request = operation.as_request("https://api.example.com/v2")
        self.assertEqual(request.method, "GET")
        self.assertEqual(
            request.url.as_str(),
            "https://api.example.com/v2/shelves/fiction/items?q=dune&pageSize=50",
        )

    def test_none_fields_are_omitted(self) -> None:
        """
        Test that None means "not sent" for query and header fields.
        """
        request = SearchOperation(shelf="a", q="x").as_request("https://api.example.com")
        self.assertNotIn("color", request.url.query)
        self.assertNotIn("Accept-Language", request.headers)

    def test_enum_and_header_serialization(self) -> None:
        """
        Test enum values and header fields on the wire.
        """
        operation = SearchOperation(shelf="a", q="x", color=Color.BLUE, locale="de-AT")
        request = operation.as_request("https://api.example.com")
        self.assertEqual(request.url.query["color"], "blue")
        self.assertEqual(request.headers["Accept-Language"], "de-AT")

    def test_accept_header_from_class_attribute(self) -> None:
        """
        Test that JsonOperation advertises JSON, without clobbering an
        explicit Accept.
        """

        class WithAccept(JsonOperation[Any]):
            path = "/x"
            accept_override: str = header("Accept")

        self.assertEqual(
            SearchOperation(shelf="a", q="x").as_request().headers["Accept"],
            "application/json",
        )
        self.assertEqual(
            WithAccept(accept_override="text/csv").as_request().headers["Accept"],
            "text/csv",
        )

    def test_list_query_values_repeat_the_parameter(self) -> None:
        """
        Test multi-value query parameters from list fields.
        """

        class Multi(JsonOperation[Any]):
            path = "/items"
            ids: list[int] = query()

        request = Multi(ids=[1, 2, 3]).as_request("https://api.example.com")
        self.assertEqual(request.url.query.get_all("ids"), ["1", "2", "3"])

    def test_dates_and_booleans_serialize_web_style(self) -> None:
        """
        Test ISO dates and true/false booleans in query and path.
        """

        class Report(JsonOperation[Any]):
            path = "/reports/{day}"
            day: datetime.date = path_param()
            detailed: bool = query()

        request = Report(day=datetime.date(2026, 8, 7), detailed=True).as_request()
        self.assertEqual(request.url.path, "/reports/2026-08-07")
        self.assertEqual(request.url.query["detailed"], "true")

    def test_custom_serializer_wins(self) -> None:
        """
        Test the per-field serialize= hook.
        """

        class Custom(JsonOperation[Any]):
            path = "/items"
            ids: list[int] = query(serialize=lambda ids: ",".join(str(i) for i in ids))

        request = Custom(ids=[1, 2]).as_request()
        self.assertEqual(request.url.query["ids"], "1,2")

    def test_unserializable_query_value_raises(self) -> None:
        """
        Test the error for values that aren't wire scalars.
        """

        class Bad(JsonOperation[Any]):
            path = "/items"
            blob: object = query()

        with self.assertRaisesRegex(ValueError, "scalar"):
            Bad(blob=object()).as_request()

    def test_none_path_param_raises(self) -> None:
        """
        Test that a None path parameter is refused (it cannot be omitted).
        """

        class Get(JsonOperation[Any]):
            path = "/items/{item_id}"
            item_id: "int | None" = path_param(default=None)

        with self.assertRaisesRegex(ValueError, "item_id"):
            Get().as_request()

    def test_path_param_value_is_one_segment(self) -> None:
        """
        Test that a path parameter value is percent-encoded as ONE path
        segment, wherever its placeholder is: neither a "/" nor a ";" in
        it changes the shape of the path.
        """

        class Get(JsonOperation[Any]):
            path = "/items/{item_id}/sub"
            item_id: str = path_param()

        cases = {
            "a/b": "https://h/v2/items/a%2Fb/sub",
            "../admin": "https://h/v2/items/..%2Fadmin/sub",
            # ";" would start matrix parameters on servers that know them
            "a;b=1": "https://h/v2/items/a%3Bb=1/sub",
            "a?b#c": "https://h/v2/items/a%3Fb%23c/sub",
            # an escape in the value is text, not an escape
            "a%2Fb": "https://h/v2/items/a%252Fb/sub",
            "x y": "https://h/v2/items/x%20y/sub",
            "ä": "https://h/v2/items/%C3%A4/sub",
            # what a segment may contain raw stays raw
            "a:b@c,d+e": "https://h/v2/items/a:b@c,d+e/sub",
        }
        for value, expected in cases.items():
            with self.subTest(value=value):
                request = Get(item_id=value).as_request("https://h/v2")
                self.assertEqual(request.url.as_str(), expected)

    def test_path_param_value_in_the_last_segment(self) -> None:
        """
        Test the same for a placeholder that ends the path.
        """

        class Get(JsonOperation[Any]):
            path = "/items/{item_id}"
            item_id: str = path_param()

        request = Get(item_id="a;b/c").as_request("https://h")
        self.assertEqual(request.url.as_str(), "https://h/items/a%3Bb%2Fc")

    def test_path_param_values_that_change_the_path_are_refused(self) -> None:
        """
        Test that an empty value, "." and ".." are refused: each would
        address another endpoint than the template says.
        """

        class Delete(JsonOperation[Any]):
            method = Method.DELETE
            path = "/items/{item_id}"
            item_id: str = path_param()

        for value in ("", ".", ".."):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "item_id"):
                    Delete(item_id=value).as_request("https://h")

    def test_path_param_allow_slash_spans_segments(self) -> None:
        """
        Test that ``path_param(allow_slash=True)`` keeps the slashes of
        the value as segment separators, encodes each segment on its own
        and still refuses empty and dot segments.
        """

        class GetFile(JsonOperation[Any]):
            path = "/repos/{repo}/contents/{file}"
            repo: str = path_param()
            file: str = path_param(allow_slash=True)

        request = GetFile(repo="r", file="docs/a b/x;y.md").as_request("https://h/v2/")
        self.assertEqual(request.url.as_str(), "https://h/v2/repos/r/contents/docs/a%20b/x%3By.md")

        for value in ("docs/../secret", "/absolute", "a//b", "a/./b", "trailing/"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "file"):
                    GetFile(repo="r", file=value).as_request("https://h")

    def test_path_template_literals_are_kept(self) -> None:
        """
        Test that the literal text of the template is encoded like any
        path — its slashes and ";" are the template author's — and that
        the base URL's own path, query and fragment survive the join.
        """

        class Cancel(JsonOperation[Any]):
            path = "/a b/100%/{item_id}:cancel"
            item_id: int = path_param()

        self.assertEqual(
            Cancel(item_id=5).as_request("https://h/p?k=v#f").url.as_str(),
            "https://h/p/a%20b/100%25/5:cancel?k=v#f",
        )
        self.assertEqual(Cancel(item_id=5).as_request().url.as_str(), "/a%20b/100%25/5:cancel")

    def test_json_field_body(self) -> None:
        """
        Test the JSON object body assembled from json_field()s.
        """

        class Create(JsonOperation[Any]):
            method = Method.POST
            path = "/items"
            name: str = json_field()
            item_color: "Color | None" = json_field("color", default=None)
            tags: "list[str] | None" = json_field(default=None)

        request = Create(name="Thing", item_color=Color.RED).as_request()
        self.assertEqual(request.body, '{"name": "Thing", "color": "red"}')
        self.assertEqual(request.headers["Content-Type"], "application/json")

    def test_json_body_whole_payload(self) -> None:
        """
        Test the whole-body JSON field, including dataclass serialization.
        """

        @dataclass
        class Draft:
            name: str
            note: "str | None" = None

        class Create(JsonOperation[Any]):
            method = Method.POST
            path = "/items"
            draft: Draft = json_body()

        request = Create(draft=Draft(name="Thing")).as_request()
        self.assertEqual(request.body, '{"name": "Thing"}')

    def test_form_field_body(self) -> None:
        """
        Test the urlencoded body assembled from form_field()s: percent
        encoding, wire-name aliases, None omission, list repetition and
        the Content-Type.
        """

        class Token(JsonOperation[Any]):
            method = Method.POST
            path = "/oauth/token"
            grant_type: str = form_field()
            client_secret: str = form_field(repr=False)
            code: "str | None" = form_field(default=None)
            scopes: "list[str] | None" = form_field("scope", default=None)

        request = Token(
            grant_type="authorization_code", client_secret="s&cret", scopes=["read", "write"]
        ).as_request("https://auth.example.com")
        self.assertEqual(
            request.body,
            "grant_type=authorization_code&client_secret=s%26cret&scope=read&scope=write",
        )
        self.assertEqual(request.headers["Content-Type"], "application/x-www-form-urlencoded")
        # the None field stayed out of the body, the secret out of the repr
        self.assertNotIn("code=", str(request.body))
        self.assertNotIn("s&cret", repr(Token(grant_type="x", client_secret="s&cret")))

    def test_multipart_body(self) -> None:
        """
        Test the multipart body assembled from multipart_field()s: text
        fields serialized like query parameters, wire names, a list as
        repeated parts, ``None`` left out, a file with its name and
        type — and the Content-Type naming the body's boundary.
        """

        class Upload(JsonOperation[Any]):
            method = Method.POST
            path = "/documents"
            title: str = multipart_field()
            color: Color = multipart_field()
            published: datetime.date = multipart_field("publishedOn")
            draft: bool = multipart_field()
            tags: "list[str]" = multipart_field("tag", default_factory=list)
            note: "str | None" = multipart_field(default=None)
            file: "Part | None" = multipart_field(default=None)

        operation = Upload(
            title="Jahresbericht",
            color=Color.RED,
            published=datetime.date(2026, 12, 2),
            draft=False,
            tags=["finance", "2026"],
            file=Part(b"%PDF-1.7", filename="bericht.pdf"),
        )
        request = operation.as_request("https://api.example.com")
        sent = request.body
        assert isinstance(sent, MultipartBody)
        self.assertEqual(request.headers["Content-Type"], sent.content_type)
        self.assertEqual(
            [(name, part.content, part.filename, part.content_type) for name, part in sent.parts],
            [
                ("title", "Jahresbericht", None, None),
                ("color", "red", None, None),
                ("publishedOn", "2026-12-02", None, None),
                ("draft", "false", None, None),
                ("tag", "finance", None, None),
                ("tag", "2026", None, None),
                ("file", b"%PDF-1.7", "bericht.pdf", "application/pdf"),
            ],
        )
        # the query is left alone
        self.assertEqual(request.url.as_str(), "https://api.example.com/documents")

    def test_multipart_content_passes_through(self) -> None:
        """
        Test the values that are content already: bytes, a producer and
        a Part go into the body as they are — also inside a list — and
        a custom serializer runs first.
        """
        producer = BytesBody(b"streamed")
        part = Part.file(__file__, content_type="text/x-python")

        class Upload(JsonOperation[Any]):
            method = Method.POST
            path = "/upload"
            raw: bytes = multipart_field()
            stream: Any = multipart_field()
            files: "list[Any]" = multipart_field("file")
            size: int = multipart_field(serialize=lambda value: f"{value} bytes")

        request = Upload(
            raw=b"\x00\x01", stream=producer, files=[part, b"second"], size=5
        ).as_request("https://api.example.com")
        sent = request.body
        assert isinstance(sent, MultipartBody)
        contents = [(name, part.content) for name, part in sent.parts]
        self.assertEqual(contents[0], ("raw", b"\x00\x01"))
        self.assertIs(contents[1][1], producer)
        self.assertIs(sent.parts[2][1], part)
        self.assertEqual(contents[3:], [("file", b"second"), ("size", "5 bytes")])

    def test_multipart_content_type_is_not_overridden(self) -> None:
        """
        Test that a Content-Type the operation sets itself is kept (the
        boundary is then the operation's business), and that the body
        is otherwise announced with its own boundary.
        """

        class Preset(JsonOperation[Any]):
            method = Method.POST
            path = "/upload"
            content_type: str = header("Content-Type")
            file: bytes = multipart_field()

        request = Preset(content_type="multipart/form-data; boundary=mine", file=b"x").as_request()
        self.assertEqual(request.headers["Content-Type"], "multipart/form-data; boundary=mine")

    def test_multipart_without_any_value_is_an_empty_form(self) -> None:
        """
        Test an operation whose multipart fields are all ``None``: an
        empty form, still announced as one.
        """

        class Upload(JsonOperation[Any]):
            method = Method.POST
            path = "/upload"
            file: "Part | None" = multipart_field(default=None)

        request = Upload().as_request("https://api.example.com")
        sent = request.body
        assert isinstance(sent, MultipartBody)
        self.assertEqual(sent.parts, ())
        self.assertTrue(
            request.headers["Content-Type"].startswith("multipart/form-data; boundary=")
        )

    def test_multipart_value_that_is_no_content_is_refused(self) -> None:
        """
        Test a value that is neither content nor a scalar: refused when
        the request is built, like an unserializable query value.
        """

        class Upload(JsonOperation[Any]):
            method = Method.POST
            path = "/upload"
            thing: Any = multipart_field()

        with self.assertRaises(ValueError):
            Upload(thing={"a": 1}).as_request()
        with self.assertRaises(ValueError):
            Upload(thing=[b"fine", object()]).as_request()

    def test_multipart_upload_through_a_client(self) -> None:
        """
        Test the whole way: an operation with a file sent through a
        client, the encoded body as the backend gets it.
        """

        class Upload(JsonOperation[Any]):
            method = Method.POST
            path = "/documents"
            title: str = multipart_field()
            file: Part = multipart_field()

        stub = StubBackend(Response(201, body='{"id": 7}'))
        client = APIClient(stub, "https://api.example.com")
        result = client.send(Upload(title="Q3", file=Part(b"%PDF-1.7", filename="q3.pdf")))
        self.assertEqual(result, {"id": 7})

        sent = stub.requests[0]
        boundary = sent.headers["Content-Type"].split("boundary=")[1]
        self.assertEqual(
            sent.body_bytes(),
            (
                f"--{boundary}\r\n"
                'Content-Disposition: form-data; name="title"\r\n'
                "\r\n"
                "Q3\r\n"
                f"--{boundary}\r\n"
                'Content-Disposition: form-data; name="file"; filename="q3.pdf"\r\n'
                "Content-Type: application/pdf\r\n"
                "\r\n"
                "%PDF-1.7\r\n"
                f"--{boundary}--\r\n"
            ).encode(),
        )

    def test_form_without_any_value_is_an_empty_body(self) -> None:
        """
        Test an operation whose form fields are all ``None``: the body
        is an empty form, still declared as one.
        """

        class Filter(JsonOperation[Any]):
            method = Method.POST
            path = "/filter"
            color: "str | None" = form_field(default=None)
            size: "str | None" = form_field(default=None)

        request = Filter().as_request("https://api.example.com")
        self.assertEqual(request.body, "")
        self.assertEqual(request.headers["Content-Type"], "application/x-www-form-urlencoded")

    def test_form_fields_do_not_touch_the_query(self) -> None:
        """
        Test that form fields go into the body only — query fields on the
        same operation keep working alongside.
        """

        class Update(JsonOperation[Any]):
            method = Method.POST
            path = "/items"
            dry_run: bool = query("dryRun", default=False)
            name: str = form_field()

        request = Update(name="Thing", dry_run=True).as_request("https://api.example.com")
        self.assertEqual(request.url.as_str(), "https://api.example.com/items?dryRun=true")
        self.assertEqual(request.body, "name=Thing")

    def test_form_content_type_is_not_overridden(self) -> None:
        """
        Test that an explicit Content-Type header field wins over the
        automatic one.
        """

        class Custom(JsonOperation[Any]):
            method = Method.POST
            path = "/items"
            content_type: str = header("Content-Type", default="application/vnd.form")
            name: str = form_field()

        request = Custom(name="x").as_request()
        self.assertEqual(request.headers.get_all("Content-Type"), ["application/vnd.form"])

    def test_default_location_can_be_form(self) -> None:
        """
        Test that a form-heavy API family can route plain fields into the
        form body via default_location.
        """

        class FormFamily(JsonOperation[Any]):
            default_location: ClassVar[Location] = Location.FORM_FIELD

        class Login(FormFamily):
            method = Method.POST
            path = "/login"
            username: str
            password: str

        request = Login(username="u", password="p w").as_request()
        self.assertEqual(request.body, "username=u&password=p+w")
        self.assertEqual(request.headers["Content-Type"], "application/x-www-form-urlencoded")

    def test_raw_body_passes_through(self) -> None:
        """
        Test the raw body field with str, bytes and a BodyProducer.
        """

        class Upload(Operation[Response]):
            method = Method.PUT
            path = "/blob"
            content: object = body()

            def load(self, response: Response) -> Response:
                return response

        for content in ("text", b"bytes", BytesBody(b"streamed")):
            with self.subTest(content=type(content).__name__):
                request = Upload(content=content).as_request()
                self.assertIs(request.body, content)
        self.assertNotIn("Content-Type", Upload(content=b"x").as_request().headers)

    def test_default_location_routes_plain_fields(self) -> None:
        """
        Test that plain fields follow default_location — the JSON-heavy
        API family case.
        """

        class JsonFamily(JsonOperation[Any]):
            default_location: ClassVar[Location] = Location.JSON_FIELD

        class Create(JsonFamily):
            method = Method.POST
            path = "/items"
            name: str
            count: int = 1

        request = Create(name="Thing").as_request()
        self.assertEqual(request.body, '{"name": "Thing", "count": 1}')

    def test_base_url_forms(self) -> None:
        """
        Test string, Url and absent base URLs (and that a passed Url is
        not mutated).
        """
        operation = SearchOperation(shelf="a", q="x")
        base = Url("https://api.example.com/v2?token=t")

        request = operation.as_request(base)
        self.assertEqual(
            request.url.as_str(),
            "https://api.example.com/v2/shelves/a/items?token=t&q=x&pageSize=25",
        )
        # the caller's Url is untouched
        self.assertEqual(base.as_str(), "https://api.example.com/v2?token=t")

        relative = operation.as_request()
        self.assertEqual(relative.url.as_str(), "/shelves/a/items?q=x&pageSize=25")

    def test_a_base_without_a_path_stands_for_the_root(self) -> None:
        """
        Test that the operation path is rendered as it is written — with
        its leading "/" — when the base URL has neither a path nor a host
        to append it to, in whichever form "no base" is given.
        """
        operation = SearchOperation(shelf="a", q="x")

        for base_url in (None, "", Url()):
            with self.subTest(base_url=base_url):
                self.assertEqual(
                    operation.as_request(base_url).url.as_str(),
                    "/shelves/a/items?q=x&pageSize=25",
                )

        # the other parts of such a base are kept
        self.assertEqual(
            operation.as_request("?token=t").url.as_str(),
            "/shelves/a/items?token=t&q=x&pageSize=25",
        )

        # the template's own "/" is not what decides
        class NoSlash(JsonOperation[Any]):
            path = "items"

        self.assertEqual(NoSlash().as_request().url.as_str(), "/items")

    def test_a_relative_base_path_stays_relative(self) -> None:
        """
        Test that a base URL which is a relative path by the caller's
        choice is appended to, not made absolute.
        """
        operation = SearchOperation(shelf="a", q="x")

        self.assertEqual(
            operation.as_request("v2").url.as_str(),
            "v2/shelves/a/items?q=x&pageSize=25",
        )
        self.assertEqual(
            operation.as_request("/v2").url.as_str(),
            "/v2/shelves/a/items?q=x&pageSize=25",
        )

    def test_the_url_is_joined_the_general_way_for_every_base(self) -> None:
        """
        Test that the URL of a request — put together inside the
        request's own copy of the base URL — is the one the general way
        of joining gives (``_joined()``, a copy of the base with the
        path appended), for bases of every shape: with and without a
        path, a trailing slash, a host, a scheme, a query, a fragment,
        userinfo, and with path params on the last segment.
        """
        bases = (
            "https://api.example.com",
            "https://api.example.com/",
            "https://api.example.com/v2",
            "https://api.example.com/v2/",
            "https://api.example.com/v2//",
            "https://api.example.com/a%20b/c",
            "https://user:secret@api.example.com:8443/v2?token=t#top",
            "https://api.example.com/v2;version=1",
            "https://api.example.com/v2;version=1/",
            "https://api.example.com;version=1",
            "//api.example.com",
            "//api.example.com/v2",
            "",
            "/",
            "v2",
            "v2/",
            "/v2",
            "?token=t",
            "#top",
            "mailto:someone@example.com",
            "file:///srv/api",
        )
        operation = SearchOperation(shelf="a/b c", q="x y")
        encoded_path = "/shelves/a%2Fb%20c/items"
        for base_url in bases:
            with self.subTest(base_url=base_url):
                expected = _joined(Url(base_url), encoded_path)
                expected.query.add("q", "x y")
                expected.query.add("pageSize", 25)

                request = operation.as_request(base_url)
                self.assertEqual(request.url.as_str(), expected.as_str())
                self.assertEqual(request.url, expected)

    def test_the_request_url_is_the_requests_own(self) -> None:
        """
        Test that the request works on a copy of the base URL: neither
        building the request nor changing its URL afterwards shows in
        the base, with and without path params on it.
        """
        operation = SearchOperation(shelf="a", q="x")
        for base_url in ("https://api.example.com/v2?token=t", "https://api.example.com/v2;v=1"):
            with self.subTest(base_url=base_url):
                base = Url(base_url)
                request = operation.as_request(base)
                self.assertIsNot(request.url, base)
                request.url.query.add("more", "1")
                request.url.path = "/elsewhere"
                self.assertEqual(base.as_str(), base_url)

    def test_a_path_template_is_taken_apart_once(self) -> None:
        """
        Test that rendering a template again reuses its parsed form, and
        that the remembered form renders every set of values right.
        """
        template = "/shelves of mine/{shelf}/items/{item}"
        _template_parts.cache_clear()
        self.assertEqual(
            _render_path(template, {"shelf": "a", "item": "1"}),
            "/shelves%20of%20mine/a/items/1",
        )
        self.assertEqual(
            _render_path(template, {"shelf": "b", "item": "2"}),
            "/shelves%20of%20mine/b/items/2",
        )
        info = _template_parts.cache_info()
        self.assertEqual((info.misses, info.hits), (1, 1))
        self.assertEqual(
            _template_parts(template),
            (("/shelves%20of%20mine/", "shelf"), ("/items/", "item")),
        )
        # a template without placeholders, and one ending in literal text
        self.assertEqual(_render_path("/ping", {}), "/ping")
        self.assertEqual(_render_path("/items/{item}/tags", {"item": "1"}), "/items/1/tags")

    def test_empty_path_uses_the_base_url(self) -> None:
        """
        Test operations against the base URL itself.
        """

        class Root(JsonOperation[Any]):
            q: str = query()

        request = Root(q="x").as_request("https://api.example.com/v2")
        self.assertEqual(request.url.as_str(), "https://api.example.com/v2?q=x")


class ParseTestCase(unittest.TestCase):
    """
    tests for check()/parse()/load() and the JSON loading
    """

    def test_parse_returns_the_loaded_payload(self) -> None:
        """
        Test the success path.
        """
        operation = SearchOperation(shelf="a", q="x")
        self.assertEqual(operation.parse(Response(200, body='{"hits": 1}')), {"hits": 1})

    def test_unexpected_status_raises_api_error(self) -> None:
        """
        Test that non-2xx responses raise, carrying the response.
        """
        operation = SearchOperation(shelf="a", q="x")
        response = Response(503, body="try later", request=Request("https://x.example"))
        with self.assertRaises(APIError) as caught:
            operation.parse(response)
        self.assertIn("503", str(caught.exception))
        self.assertIs(caught.exception.response, response)
        self.assertIs(caught.exception.request, response.request)

    def test_check_can_be_overridden(self) -> None:
        """
        Test per-operation status policies (404 tolerated here).
        """

        class Lenient(JsonOperation[Any]):
            path = "/items"

            def check(self, response: Response) -> None:
                if response.status != 404:
                    super().check(response)

            def load(self, response: Response) -> Any:
                if response.status == 404:
                    return None
                return super().load(response)

        self.assertIsNone(Lenient().parse(Response(404)))

    def test_empty_json_body_raises(self) -> None:
        """
        Test the empty-body APIError of JsonOperation.
        """
        operation = SearchOperation(shelf="a", q="x")
        with self.assertRaisesRegex(APIError, "JSON body"):
            operation.parse(Response(200))

    def test_malformed_json_body_raises(self) -> None:
        """
        Test the malformed-body APIError of JsonOperation, chaining the
        decoder error.
        """
        operation = SearchOperation(shelf="a", q="x")
        with self.assertRaisesRegex(APIError, "malformed") as caught:
            operation.parse(Response(200, body="{nope"))
        self.assertIsNotNone(caught.exception.__cause__)

    def test_unusable_bodies_raise_payload_errors(self) -> None:
        """
        Test that an empty and a malformed body raise PayloadError — an
        APIError of its own class, so that these failures can be told
        apart from unexpected statuses — while a bad status stays a
        plain APIError.
        """
        operation = SearchOperation(shelf="a", q="x")
        for payload in (None, "", "   ", "<html>busy</html>", '{"cut": "off'):
            with self.subTest(payload=payload):
                response = Response(200, body=payload)
                with self.assertRaises(PayloadError) as caught:
                    operation.parse(response)
                self.assertIs(caught.exception.response, response)
        with self.assertRaises(APIError) as refused:
            operation.parse(Response(500, body="<html>busy</html>"))
        self.assertNotIsInstance(refused.exception, PayloadError)

    def test_undecodable_bodies_raise_payload_errors(self) -> None:
        """
        Test that a body which cannot be decoded as text — invalid bytes
        for its charset, or a charset Python does not know — is an
        unusable payload as well, not a stray UnicodeDecodeError or
        LookupError.
        """
        operation = SearchOperation(shelf="a", q="x")
        responses = [
            Response(200, body=b"\xff{}"),
            Response(200, headers={"Content-Type": "application/json; charset=bogus"}, body=b"{}"),
        ]
        for response in responses:
            with self.subTest(response=response):
                with self.assertRaisesRegex(PayloadError, "cannot decode") as caught:
                    operation.parse(response)
                self.assertIs(caught.exception.response, response)
                self.assertIsNotNone(caught.exception.__cause__)

    def test_load_json_produces_typed_results(self) -> None:
        """
        Test a typed operation end to end through parse().
        """

        @dataclass
        class Item:
            id: int
            name: str

        class GetItem(JsonOperation[Item]):
            path = "/items/{item_id}"
            item_id: int = path_param()

            def load_json(self, data: Any) -> Item:
                return Item(id=data["id"], name=data["name"])

        item = GetItem(item_id=1).parse(Response(200, body='{"id": 1, "name": "x"}'))
        self.assertEqual(item, Item(id=1, name="x"))


class SerializeJsonValueTestCase(unittest.TestCase):
    """
    tests for :py:meth:`action0.client.operation.Operation.serialize_json_value`
    """

    def setUp(self) -> None:
        self.operation = SearchOperation(shelf="a", q="x")

    def test_nested_structures(self) -> None:
        """
        Test dataclasses, mappings, sequences and scalars nested freely.
        """

        @dataclass
        class Inner:
            when: datetime.datetime
            color: Color
            note: "str | None" = None

        value = {
            "items": [Inner(when=datetime.datetime(2026, 8, 7, 12, 30), color=Color.RED)],
            "count": 1,
            "skip": None,
        }
        self.assertEqual(
            self.operation.serialize_json_value(value),
            {"items": [{"when": "2026-08-07T12:30:00", "color": "red"}], "count": 1},
        )

    def test_unserializable_value_raises(self) -> None:
        """
        Test the error for values without a JSON representation.
        """
        with self.assertRaisesRegex(ValueError, "JSON"):
            self.operation.serialize_json_value(object())


class RequestOptionsTestCase(unittest.TestCase):
    """
    tests for :py:attr:`action0.client.operation.Operation.request_options`
    """

    def test_no_options_by_default(self) -> None:
        """
        Test that an operation without options leaves the request's meta
        untouched.
        """
        request = SearchOperation(shelf="a", q="thing").as_request()
        self.assertEqual(request.meta, {})

    def test_class_level_options_are_applied_to_every_request(self) -> None:
        """
        Test that the options declared on the class ride along on each
        request the operation builds.
        """

        class Translate(JsonOperation[Any]):
            method = Method.POST
            path = "/translate"
            request_options = RequestOptions(retry_safe=True)
            text: str = json_field()

        for text in ("hello", "world"):
            request = Translate(text=text).as_request("https://api.example.com")
            self.assertIs(RequestOptions.of(request), Translate.request_options)

    def test_subclass_replaces_the_inherited_options(self) -> None:
        """
        Test plain class-attribute semantics: a subclass inherits the
        options, and its own assignment replaces them as a whole — empty
        options to leave everything undecided again.
        """

        class Search(JsonOperation[Any]):
            method = Method.POST
            path = "/search"
            request_options = RequestOptions(retry_safe=True)

        class Inherited(Search):
            pass

        class Replaced(Search):
            request_options = RequestOptions(retry_safe=False)

        class Cleared(Search):
            request_options = RequestOptions()

        self.assertIs(RequestOptions.of(Inherited().as_request()).retry_safe, True)
        self.assertIs(RequestOptions.of(Replaced().as_request()).retry_safe, False)
        self.assertIsNone(RequestOptions.of(Cleared().as_request()).retry_safe)

    def test_options_depending_on_field_values(self) -> None:
        """
        Test the dynamic form: an as_request() override applies options
        computed from the instance on top of the class-level ones.
        """

        class Submit(JsonOperation[Any]):
            method = Method.POST
            path = "/jobs"
            request_options = RequestOptions(retry_safe=False)
            dry_run: bool = json_field(default=False)

            def as_request(self, base_url: "str | Url | None" = None) -> Request:
                request = super().as_request(base_url)
                if self.dry_run:
                    RequestOptions(retry_safe=True).apply(request)
                return request

        self.assertIs(RequestOptions.of(Submit().as_request()).retry_safe, False)
        self.assertIs(RequestOptions.of(Submit(dry_run=True).as_request()).retry_safe, True)
        # the shared class-level instance is never modified
        self.assertEqual(Submit.request_options, RequestOptions(retry_safe=False))
