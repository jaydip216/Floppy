"""Tests for zero-dependency Prometheus service metrics."""

import json
import tempfile
from pathlib import Path
from unittest import mock

from django.http import HttpResponse
from django.test import RequestFactory, SimpleTestCase, TestCase, override_settings
from django.urls import ResolverMatch

from app import metrics
from app.models import Item


class MetricsEndpointTests(TestCase):
    def setUp(self):
        metrics.reset_all_metrics()

    @override_settings(
        METRICS_ENABLED=False, METRICS_TOKEN="", METRICS_MULTIPROC_DIR=""
    )
    def test_disabled_returns_404(self):
        for path in ("/metrics", "/metrics/"):
            with self.subTest(path=path):
                response = self.client.get(path)
                self.assertEqual(response.status_code, 404)

    @override_settings(METRICS_ENABLED=True, METRICS_TOKEN="", METRICS_MULTIPROC_DIR="")
    def test_enabled_anonymous_scrape_returns_prometheus_format(self):
        ping_response = self.client.get("/ping/")
        self.assertEqual(ping_response.status_code, 200)

        for path in ("/metrics", "/metrics/"):
            with self.subTest(path=path):
                response = self.client.get(path)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(
                    response["Content-Type"],
                    metrics.PROMETHEUS_CONTENT_TYPE,
                )
                self.assertEqual(response["Cache-Control"], "no-store")
                body = response.content.decode("utf-8")
                self.assertIn("# HELP floppy_http_requests_total", body)
                self.assertIn("# TYPE floppy_http_requests_total counter", body)
                self.assertIn(
                    'floppy_http_requests_total{method="GET",route="/ping/",status="200"} 1',
                    body,
                )
                self.assertNotIn('route="/metrics"', body)
                self.assertNotIn('route="/metrics/"', body)
                self.assertIn("floppy_build_info{", body)
                self.assertTrue(body.endswith("\n"))

    @override_settings(
        METRICS_ENABLED=True,
        METRICS_TOKEN="super-secret-scrape-token",
        METRICS_MULTIPROC_DIR="",
    )
    def test_bearer_token_required_when_configured(self):
        missing = self.client.get("/metrics")
        self.assertEqual(missing.status_code, 401)
        self.assertEqual(missing["WWW-Authenticate"], "Bearer")

        wrong = self.client.get("/metrics", HTTP_AUTHORIZATION="Bearer wrong")
        self.assertEqual(wrong.status_code, 401)

        basic = self.client.get("/metrics", HTTP_AUTHORIZATION="Basic abc")
        self.assertEqual(basic.status_code, 401)

        ok = self.client.get(
            "/metrics",
            HTTP_AUTHORIZATION="Bearer super-secret-scrape-token",
        )
        self.assertEqual(ok.status_code, 200)

    @override_settings(METRICS_ENABLED=True, METRICS_TOKEN="", METRICS_MULTIPROC_DIR="")
    def test_post_rejected_with_405(self):
        response = self.client.post("/metrics")
        self.assertEqual(response.status_code, 405)

    @override_settings(METRICS_ENABLED=True, METRICS_TOKEN="", METRICS_MULTIPROC_DIR="")
    def test_db_queries_are_recorded_during_requests(self):
        factory = RequestFactory()
        request = factory.get("/items/12345")
        request.resolver_match = ResolverMatch(
            func=lambda _r: None,
            args=(),
            kwargs={},
            route="items/<int:item_id>",
        )

        def view(_request):
            list(Item.objects.all())
            return HttpResponse("ok")

        middleware = metrics.PrometheusMetricsMiddleware(view)
        response = middleware(request)
        self.assertEqual(response.status_code, 200)

        body = metrics.render_prometheus_metrics()
        self.assertIn(
            'floppy_http_requests_total{method="GET",route="/items/<int:item_id>",status="200"} 1',
            body,
        )
        self.assertIn('floppy_db_queries_total{operation="select"} 1', body)
        self.assertIn('floppy_db_query_duration_seconds_bucket{le="+Inf"} 1', body)
        self.assertIn("floppy_db_query_duration_seconds_count 1", body)
        self.assertIn("floppy_http_requests_in_progress 0", body)


class MetricsUnitTests(SimpleTestCase):
    def setUp(self):
        metrics.reset_all_metrics()
        self.factory = RequestFactory()

    @override_settings(METRICS_ENABLED=False, METRICS_MULTIPROC_DIR="")
    def test_middleware_and_celery_are_noops_when_disabled(self):
        called = False

        def view(_request):
            nonlocal called
            called = True
            return HttpResponse("ok")

        middleware = metrics.PrometheusMetricsMiddleware(view)
        response = middleware(self.factory.get("/ping/"))
        self.assertEqual(response.status_code, 200)
        self.assertTrue(called)

        metrics.record_celery_task_start("id-1", "app.tasks.demo")
        metrics.record_celery_task_finish("id-1", "app.tasks.demo", "SUCCESS")

        body = metrics.render_prometheus_metrics()
        self.assertNotIn("floppy_http_requests_total{", body)
        self.assertNotIn("floppy_celery_tasks_total{", body)

    @override_settings(METRICS_ENABLED=True, METRICS_MULTIPROC_DIR="")
    def test_unhandled_exception_records_500_and_exception_counter(self):
        request = self.factory.post("/explode/42")
        request.resolver_match = ResolverMatch(
            func=lambda _r: None,
            args=(),
            kwargs={},
            route="explode/<int:id>",
        )

        def boom(_request):
            raise RuntimeError("kaboom")

        middleware = metrics.PrometheusMetricsMiddleware(boom)
        with self.assertRaises(RuntimeError):
            middleware(request)

        body = metrics.render_prometheus_metrics()
        self.assertIn(
            'floppy_http_requests_total{method="POST",route="/explode/<int:id>",status="500"} 1',
            body,
        )
        self.assertIn(
            'floppy_http_exceptions_total{method="POST",route="/explode/<int:id>",exception_type="RuntimeError"} 1',
            body,
        )
        self.assertIn("floppy_http_requests_in_progress 0", body)

    @override_settings(METRICS_ENABLED=True, METRICS_MULTIPROC_DIR="")
    def test_unmatched_404_uses_low_cardinality_route_label(self):
        middleware = metrics.PrometheusMetricsMiddleware(
            lambda _request: HttpResponse(status=404),
        )
        middleware(self.factory.get("/secret-token-should-not-leak"))
        body = metrics.render_prometheus_metrics()
        self.assertIn(
            'floppy_http_requests_total{method="GET",route="unmatched",status="404"} 1',
            body,
        )
        self.assertNotIn("secret-token-should-not-leak", body)

    @override_settings(METRICS_ENABLED=True, METRICS_MULTIPROC_DIR="")
    def test_celery_task_lifecycle_metrics(self):
        metrics.record_celery_task_start("t1", "app.tasks.sync")
        metrics.record_celery_task_finish("t1", "app.tasks.sync", "SUCCESS")
        metrics.record_celery_task_start("t2", "app.tasks.sync")
        metrics.record_celery_task_finish("t2", "app.tasks.sync", "FAILURE")
        metrics.record_celery_task_start("t3", "app.tasks.sync")
        metrics.record_celery_task_finish("t3", "app.tasks.sync", "RETRY")

        body = metrics.render_prometheus_metrics()
        self.assertIn(
            'floppy_celery_tasks_total{task="app.tasks.sync",state="started"} 3',
            body,
        )
        self.assertIn(
            'floppy_celery_tasks_total{task="app.tasks.sync",state="succeeded"} 1',
            body,
        )
        self.assertIn(
            'floppy_celery_tasks_total{task="app.tasks.sync",state="failed"} 1',
            body,
        )
        self.assertIn(
            'floppy_celery_tasks_total{task="app.tasks.sync",state="retried"} 1',
            body,
        )
        self.assertIn(
            'floppy_celery_task_duration_seconds_count{task="app.tasks.sync"} 3', body
        )
        self.assertIn("floppy_celery_tasks_in_progress 0", body)

    def test_label_escaping(self):
        self.assertEqual(
            metrics._escape_label('a"b\\c\nd'),
            'a\\"b\\\\c\\nd',
        )

    def test_multiproc_aggregates_live_and_rolls_over_dead_workers(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            dead_snap = root / "worker-background-999999-dead01.json"
            dead_snap.write_text(
                json.dumps(
                    {
                        "pid": 999999,
                        "role": "background",
                        "boot_nonce": "dead01",
                        "start_time": 100.0,
                        "cpu_seconds": 12.5,
                        "rss_bytes": 5000,
                        "anon_bytes": 4000,
                        "http_in_progress": 2,
                        "celery_in_progress": 1,
                        "counters": {
                            "floppy_celery_tasks_total": {
                                '["app.tasks.import","succeeded"]': 4,
                            },
                        },
                        "histograms": {
                            "floppy_celery_task_duration_seconds": {
                                '["app.tasks.import"]': {
                                    "buckets": [0, 0, 0, 0, 4, 4, 4, 4, 4, 4, 4, 4],
                                    "sum": 3.5,
                                    "count": 4,
                                },
                            },
                        },
                    },
                ),
                encoding="utf-8",
            )

            with (
                override_settings(
                    METRICS_ENABLED=True,
                    METRICS_MULTIPROC_DIR=str(root),
                    METRICS_FLUSH_INTERVAL_SECONDS=0.0,
                ),
                mock.patch.object(metrics, "_is_pid_alive", return_value=False),
            ):
                metrics.record_http_request("GET", "/ping/", 200, 0.02)
                body = metrics.render_prometheus_metrics()
                self.assertFalse(dead_snap.exists())
                self.assertTrue((root / "retired.json").exists())
                self.assertIn(
                    'floppy_celery_tasks_total{task="app.tasks.import",state="succeeded"} 4',
                    body,
                )
                self.assertIn(
                    'floppy_http_requests_total{method="GET",route="/ping/",status="200"} 1',
                    body,
                )
                self.assertIn(
                    'floppy_celery_task_duration_seconds_count{task="app.tasks.import"} 4',
                    body,
                )
                # Dead worker's in-progress gauges must not remain stuck.
                self.assertIn("floppy_http_requests_in_progress 0", body)
                self.assertIn("floppy_celery_tasks_in_progress 0", body)

                # Explicit retirement folds current worker into retired.json.
                metrics.flush_and_retire()
                retired = json.loads(
                    (root / "retired.json").read_text(encoding="utf-8")
                )
                self.assertEqual(
                    retired["counters"]["floppy_http_requests_total"][
                        '["GET","/ping/","200"]'
                    ],
                    1,
                )
                self.assertEqual(
                    retired["counters"]["floppy_celery_tasks_total"][
                        '["app.tasks.import","succeeded"]'
                    ],
                    4,
                )

    @override_settings(METRICS_ENABLED=True, METRICS_MULTIPROC_DIR="")
    def test_reset_for_fork_clears_inherited_state(self):
        metrics.record_http_request("GET", "/ping/", 200, 0.01)
        old_nonce = metrics._state.boot_nonce
        metrics.reset_for_fork()
        self.assertNotEqual(metrics._state.boot_nonce, old_nonce)
        body = metrics.render_prometheus_metrics()
        self.assertNotIn("floppy_http_requests_total{", body)
