import pytest
from tests import *

HTML = '<html><body><h1>This is a test page for node 70-HTML</h1><p>There is nothing to read here.</p><ol><li>Blue</li><li>Red</li></ol><span><img src="foo.png"></span></body></html>'

@pytest.mark.describe('HTML node')
class TestHtmlNode:
    @pytest.mark.asyncio
    @pytest.mark.it('should be loaded')
    async def test_loaded(self):
        pass

    @pytest.mark.asyncio
    @pytest.mark.it('should retrieve header contents if asked to by msg.select')
    async def test_select(self):
        msgs = await run_single_node_with_msgs_ntimes({"id":"1","type":"html"}, [{"payload":HTML,"select":"body h1"}], 1)
        assert msgs[0]["payload"] == ["This is a test page for node 70-HTML"]

    @pytest.mark.asyncio
    @pytest.mark.it('should retrieve header contents if asked to by msg.select - alternative in property')
    async def test_alt_property(self):
        msgs = await run_single_node_with_msgs_ntimes({"id":"1","type":"html","property":"foo"}, [{"foo":HTML,"select":"h1"}], 1)
        assert msgs[0]["foo"] == ["This is a test page for node 70-HTML"]

    @pytest.mark.asyncio
    @pytest.mark.it('should retrieve header contents if asked to by msg.select - alternative in and out properties')
    async def test_alt_in_out(self):
        msgs = await run_single_node_with_msgs_ntimes({"id":"1","type":"html","property":"foo","outproperty":"bar","tag":"h1"}, [{"foo":HTML}], 1)
        assert msgs[0]["bar"] == ["This is a test page for node 70-HTML"]

    @pytest.mark.asyncio
    @pytest.mark.it('should emit an empty array if no matching elements')
    async def test_empty(self):
        msgs = await run_single_node_with_msgs_ntimes({"id":"1","type":"html","tag":"h4"}, [{"payload":HTML}], 1)
        assert msgs[0]["payload"] == []

    @pytest.mark.asyncio
    @pytest.mark.it('should retrieve paragraph contents when specified')
    async def test_text(self):
        msgs = await run_single_node_with_msgs_ntimes({"id":"1","type":"html","ret":"text","tag":"p"}, [{"payload":HTML}], 1)
        assert msgs[0]["payload"] == ["There is nothing to read here."]

    @pytest.mark.asyncio
    @pytest.mark.it('should retrieve list contents as an array of html as default')
    async def test_html(self):
        msgs = await run_single_node_with_msgs_ntimes({"id":"1","type":"html","tag":"ol"}, [{"payload":HTML}], 1)
        assert "<li>Blue</li>" in msgs[0]["payload"][0]

    @pytest.mark.asyncio
    @pytest.mark.it('should retrieve list contents as an array of text')
    async def test_list_text(self):
        msgs = await run_single_node_with_msgs_ntimes({"id":"1","type":"html","tag":"ol","ret":"text"}, [{"payload":HTML}], 1)
        assert "Blue" in msgs[0]["payload"][0]

    @pytest.mark.asyncio
    @pytest.mark.it('should fix up a unclosed tag')
    async def test_unclosed(self):
        msgs = await run_single_node_with_msgs_ntimes({"id":"1","type":"html","tag":"span"}, [{"payload":HTML}], 1)
        assert '<img src="foo.png">' in msgs[0]["payload"][0]

    @pytest.mark.asyncio
    @pytest.mark.it('should retrieve an attribute from a tag')
    async def test_attr(self):
        msgs = await run_single_node_with_msgs_ntimes({"id":"1","type":"html","tag":"span img","ret":"attr"}, [{"payload":HTML}], 1)
        assert msgs[0]["payload"][0]["src"] == "foo.png"

    @pytest.mark.skip(reason='Error logging assertions are not exposed by the pytest bridge')
    @pytest.mark.it('should log on error')
    def test_error_log(self): pass

    @pytest.mark.asyncio
    @pytest.mark.it('should pass through if payload empty')
    async def test_missing(self):
        msgs = await run_single_node_with_msgs_ntimes({"id":"1","type":"html"}, [{"topic":"bar"}], 1)
        assert msgs[0] == {"topic":"bar"}

@pytest.mark.describe('HTML node multiple messages')
class TestHtmlNodeMultiple:
    @pytest.mark.asyncio
    @pytest.mark.it('should retrieve list contents as html as default with output as multiple msgs')
    async def test_multi_html(self):
        msgs = await run_flow_for_seconds(
            [{"id": "0", "type": "tab"}, {"id": "1", "z": "0", "type": "html", "tag": "li", "as": "multi", "wires": [["2"]]}, {"id": "2", "z": "0", "type": "test-once"}],
            [{"payload": "<ol><li>Blue</li><li>Red</li></ol>"}], 0.2)
        assert [msg["payload"] for msg in msgs] == ["Blue", "Red"]

    @pytest.mark.asyncio
    @pytest.mark.it('should retrieve list contents as html as default with output as multiple msgs - alternative property')
    async def test_multi_html_alt(self):
        msgs = await run_flow_for_seconds(
            [{"id": "0", "type": "tab"}, {"id": "1", "z": "0", "type": "html", "property": "html", "tag": "li", "as": "multi", "wires": [["2"]]}, {"id": "2", "z": "0", "type": "test-once"}],
            [{"html": "<ol><li>Blue</li><li>Red</li></ol>"}], 0.2)
        assert [msg["html"] for msg in msgs] == ["Blue", "Red"]

    @pytest.mark.asyncio
    @pytest.mark.it('should retrieve list contents as text with output as multiple msgs ')
    async def test_multi_text(self):
        msgs = await run_flow_for_seconds(
            [{"id": "0", "type": "tab"}, {"id": "1", "z": "0", "type": "html", "tag": "li", "ret": "text", "as": "multi", "wires": [["2"]]}, {"id": "2", "z": "0", "type": "test-once"}],
            [{"payload": "<ol><li>Blue</li><li>Red</li></ol>"}], 0.2)
        assert [msg["payload"] for msg in msgs] == ["Blue", "Red"]

    @pytest.mark.asyncio
    @pytest.mark.it('should retrieve an attribute from a tag')
    async def test_multi_attr(self):
        msgs = await run_flow_for_seconds(
            [{"id": "0", "type": "tab"}, {"id": "1", "z": "0", "type": "html", "tag": "img", "ret": "attr", "as": "multi", "wires": [["2"]]}, {"id": "2", "z": "0", "type": "test-once"}],
            [{"payload": '<div><img src="a.png"><img src="b.png"></div>'}], 0.2)
        assert [msg["payload"]["src"] for msg in msgs] == ["a.png", "b.png"]

    @pytest.mark.asyncio
    @pytest.mark.it('should not reuse message')
    async def test_multi_reuse(self):
        msgs = await run_flow_for_seconds(
            [{"id": "0", "type": "tab"}, {"id": "1", "z": "0", "type": "html", "tag": "li", "as": "multi", "wires": [["2"]]}, {"id": "2", "z": "0", "type": "test-once"}],
            [{"payload": "<ol><li>Blue</li><li>Red</li></ol>", "marker": "keep"}], 0.2)
        assert msgs[0] is not msgs[1]
        assert all(msg["marker"] == "keep" for msg in msgs)

@pytest.mark.describe('HTML node')
class TestHtmlNode5012:
    @pytest.mark.asyncio
    @pytest.mark.it('should exclude script, style and comment contents when retrieving text')
    async def test_text_excludes_non_text_nodes(self):
        html = '<div>before<script>bad()</script><!-- hidden --><style>.x{}</style>after</div>'
        msgs = await run_single_node_with_msgs_ntimes(
            {"type": "html", "ret": "text", "tag": "div"}, [{"payload": html}], 1)
        assert msgs[0]["payload"] == ["beforeafter"]

    @pytest.mark.asyncio
    @pytest.mark.it('should not encode non-ASCII characters in returned html')
    async def test_html_preserves_non_ascii(self):
        msgs = await run_single_node_with_msgs_ntimes(
            {"type": "html", "ret": "html", "tag": "div"}, [{"payload": "<div>café</div>"}], 1)
        assert "café" in msgs[0]["payload"][0]

    @pytest.mark.asyncio
    @pytest.mark.it('should not modify character references in comments in returned html')
    async def test_html_preserves_comment_references(self):
        msgs = await run_single_node_with_msgs_ntimes(
            {"type": "html", "ret": "html", "tag": "div"},
            [{"payload": "<div><!-- &#xE9; --><span>x</span></div>"}], 1)
        assert "<!-- &#xE9; -->" in msgs[0]["payload"][0]

@pytest.mark.describe('HTML node multiple messages')
class TestHtmlNodeMultiple5012:
    @pytest.mark.asyncio
    @pytest.mark.it('should not encode non-ASCII characters in html with output as multiple msgs')
    async def test_multi_html_non_ascii(self):
        msgs = await run_flow_for_seconds(
            [{"id": "0", "type": "tab"}, {"id": "1", "z": "0", "type": "html", "tag": "p", "as": "multi", "wires": [["2"]]}, {"id": "2", "z": "0", "type": "test-once"}],
            [{"payload": "<div><p>café</p><p>日本語</p></div>"}], 0.2)
        assert [msg["payload"] for msg in msgs] == ["café", "日本語"]

@pytest.mark.describe('HTML node')
class TestHtmlNodeMultiple5012More:
    @pytest.mark.asyncio
    @pytest.mark.it('should exclude script, style and comment contents when retrieving text as multiple msgs')
    async def test_multi_text_excludes_non_text_nodes(self):
        msgs = await run_flow_for_seconds(
            [{"id": "0", "type": "tab"}, {"id": "1", "z": "0", "type": "html", "tag": "p", "ret": "text", "as": "multi", "wires": [["2"]]}, {"id": "2", "z": "0", "type": "test-once"}],
            [{"payload": "<p>one<script>s()</script></p><p><style>.b{}</style>two</p>"}], 0.2)
        assert [msg["payload"] for msg in msgs] == ["one", "two"]
