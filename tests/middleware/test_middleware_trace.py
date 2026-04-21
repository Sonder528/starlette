from __future__ import annotations

import pytest

from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.middleware.base import BaseHTTPMiddleware, MiddlewareTrace, MiddlewareTraceStep
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response
from starlette.routing import Route
from starlette.testclient import TestClient


class TrackingMiddlewareA(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next) -> Response:
        request.state.track_a = "entered"
        response = await call_next(request)
        response.headers["X-Track-A"] = "processed"
        return response


class TrackingMiddlewareB(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next) -> Response:
        request.state.track_b = "entered"
        response = await call_next(request)
        response.headers["X-Track-B"] = "processed"
        return response


class TrackingMiddlewareC(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next) -> Response:
        request.state.track_c = "entered"
        response = await call_next(request)
        response.headers["X-Track-C"] = "processed"
        return response


def homepage(request: Request) -> PlainTextResponse:
    return PlainTextResponse("Homepage")


@pytest.fixture
def app_with_multiple_middlewares():
    return Starlette(
        routes=[Route("/", homepage)],
        middleware=[
            Middleware(TrackingMiddlewareA),
            Middleware(TrackingMiddlewareB),
            Middleware(TrackingMiddlewareC),
        ],
    )


def test_middleware_trace_disabled_by_default(app_with_multiple_middlewares):
    client = TestClient(app_with_multiple_middlewares)
    response = client.get("/")
    assert response.status_code == 200
    assert not hasattr(response, "middleware_trace")


def test_middleware_trace_enabled(app_with_multiple_middlewares):
    client = TestClient(app_with_multiple_middlewares, trace_middleware=True)
    response = client.get("/")
    assert response.status_code == 200
    assert hasattr(response, "middleware_trace")
    trace = response.middleware_trace
    assert isinstance(trace, MiddlewareTrace)
    assert len(trace.steps) == 3


def test_middleware_trace_steps_order(app_with_multiple_middlewares):
    client = TestClient(app_with_multiple_middlewares, trace_middleware=True)
    response = client.get("/")
    trace = response.middleware_trace
    assert len(trace.steps) == 3
    assert trace.steps[0].middleware_name == "TrackingMiddlewareC"
    assert trace.steps[1].middleware_name == "TrackingMiddlewareB"
    assert trace.steps[2].middleware_name == "TrackingMiddlewareA"


def test_middleware_trace_contains_response_status(app_with_multiple_middlewares):
    client = TestClient(app_with_multiple_middlewares, trace_middleware=True)
    response = client.get("/")
    trace = response.middleware_trace
    for step in trace.steps:
        assert step.response_status == 200
        assert step.duration_ns is not None
        assert step.duration_ns > 0


def test_middleware_trace_contains_state_modifications(app_with_multiple_middlewares):
    client = TestClient(app_with_multiple_middlewares, trace_middleware=True)
    response = client.get("/")
    trace = response.middleware_trace
    assert len(trace.steps) == 3
    for step in trace.steps:
        if "added_state" in step.modifications:
            added_state = step.modifications["added_state"]
            if step.middleware_name == "TrackingMiddlewareC":
                assert "track_c" in added_state
            elif step.middleware_name == "TrackingMiddlewareB":
                assert "track_b" in added_state
            elif step.middleware_name == "TrackingMiddlewareA":
                assert "track_a" in added_state


def test_single_middleware_trace():
    class SingleMiddleware(BaseHTTPMiddleware):
        async def dispatch(self, request: Request, call_next) -> Response:
            request.state.single = "test"
            response = await call_next(request)
            response.headers["X-Single"] = "yes"
            return response

    app = Starlette(
        routes=[Route("/", homepage)],
        middleware=[Middleware(SingleMiddleware)],
    )
    client = TestClient(app, trace_middleware=True)
    response = client.get("/")
    assert response.status_code == 200
    assert response.headers["X-Single"] == "yes"
    trace = response.middleware_trace
    assert len(trace.steps) == 1
    step = trace.steps[0]
    assert step.middleware_name == "SingleMiddleware"
    assert step.response_status == 200
    assert step.duration_ns is not None
    assert step.duration_ns > 0
    assert "added_state" in step.modifications
    assert "single" in step.modifications["added_state"]
    assert step.modifications["added_state"]["single"] == "test"
    response_headers_dict = dict(step.response_headers or [])
    assert b"x-single" in response_headers_dict


def test_middleware_trace_without_modifications():
    class PassThroughMiddleware(BaseHTTPMiddleware):
        async def dispatch(self, request: Request, call_next) -> Response:
            return await call_next(request)

    app = Starlette(
        routes=[Route("/", homepage)],
        middleware=[Middleware(PassThroughMiddleware)],
    )
    client = TestClient(app, trace_middleware=True)
    response = client.get("/")
    assert response.status_code == 200
    trace = response.middleware_trace
    assert len(trace.steps) == 1
    step = trace.steps[0]
    assert step.middleware_name == "PassThroughMiddleware"
    assert step.response_status == 200


def test_middleware_trace_step_dataclass():
    step = MiddlewareTraceStep(
        middleware_name="TestMiddleware",
        request_headers=[(b"content-type", b"text/plain")],
        request_state={"key": "value"},
    )
    assert step.middleware_name == "TestMiddleware"
    assert step.request_headers == [(b"content-type", b"text/plain")]
    assert step.request_state == {"key": "value"}
    assert step.response_status is None
    assert step.response_headers is None
    assert step.duration_ns is None
    assert step.modifications == {}


def test_middleware_trace_dataclass():
    step = MiddlewareTraceStep(
        middleware_name="TestMiddleware",
        request_headers=[],
        request_state={},
    )
    trace = MiddlewareTrace(
        steps=[step],
        final_response_status=200,
        final_response_headers=[(b"content-type", b"text/plain")],
        total_duration_ns=1000,
    )
    assert len(trace.steps) == 1
    assert trace.steps[0] == step
    assert trace.final_response_status == 200
    assert trace.final_response_headers == [(b"content-type", b"text/plain")]
    assert trace.total_duration_ns == 1000