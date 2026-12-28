"""Final review of stage 1: what must hold on the hourly tab whichever comes first on a phone, the box of cautions or the
headline. Report: docs/validation/s1-final-round-review.md, section 8."""

from __future__ import annotations

from tests.reports.test_qa_site import panel as panel  # the fixtures
from tests.reports.test_qa_site import root as root
from tests.reports.test_qa_site import site as site


def test_the_main_cautions_follow_the_headline_at_once_and_the_box_comes_before_the_charts(panel):
    nodes = [id(n) for n in panel.all()]
    at = {k: nodes.index(id(n)) for k, n in (("lead", panel.one("p", cls="lead")), ("first", panel.one(cls="first")))}
    at |= {k: nodes.index(id(panel.all(tag)[0])) for k, tag in (("table", "table"), ("chart", "figure"))}
    at["box"] = nodes.index(id(panel.one("aside")))
    assert at["lead"] < at["first"] < at["table"] < at["chart"] and at["box"] < at["chart"]
    between = panel.all()[at["lead"] : at["first"]]
    assert not any(n.tag in ("p", "table", "figure", "svg") for n in between[1:])
    assert len(panel.one(cls="first").all("li")) >= 3
