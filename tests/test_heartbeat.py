from unittest.mock import MagicMock, patch
import urllib.error

from src.mdb_sync.config import settings
from src.mdb_sync.scheduler.sync_scheduler import SyncScheduler
from src.mdb_sync.utils.heartbeat import get_heartbeat_url, send_heartbeat


def test_heartbeat_default_settings(capsys):
    assert settings.HEARTBEAT_ENDPOINT == "/api/v1/health"
    assert settings.HEARTBEAT_INTERVAL_SECONDS == 45
    with capsys.disabled():
        print(
            f"\n[settings] base_url={settings.HEARTBEAT_BASE_URL!r}, "
            f"endpoint={settings.HEARTBEAT_ENDPOINT}, "
            f"interval={settings.HEARTBEAT_INTERVAL_SECONDS}s"
        )


def test_get_heartbeat_url_formatting(capsys):
    with patch.object(settings, "HEARTBEAT_BASE_URL", ""):
        empty_url = get_heartbeat_url()
        blank_url = get_heartbeat_url("   ")
        assert empty_url is None
        assert blank_url is None

    with patch.object(settings, "HEARTBEAT_BASE_URL", "https://backend.example.com/"):
        trailing_slash_url = get_heartbeat_url()
        assert trailing_slash_url == "https://backend.example.com/api/v1/health"

    custom_url = get_heartbeat_url("http://localhost:9000")
    assert custom_url == "http://localhost:9000/api/v1/health"
    with capsys.disabled():
        print(f"\n[url_formatting] trailing_slash={trailing_slash_url}, custom={custom_url}")


@patch("src.mdb_sync.utils.heartbeat.urllib.request.urlopen")
def test_send_heartbeat_skips_when_unconfigured(mock_urlopen, capsys):
    with patch.object(settings, "HEARTBEAT_BASE_URL", ""):
        result = send_heartbeat()
        assert result is False
    mock_urlopen.assert_not_called()
    with capsys.disabled():
        print(f"\n[unconfigured] send_heartbeat() -> {result} (urlopen calls: {mock_urlopen.call_count})")


@patch("src.mdb_sync.utils.heartbeat.urllib.request.urlopen")
def test_send_heartbeat_success(mock_urlopen, capsys):
    mock_resp = MagicMock()
    mock_resp.status = 200
    mock_resp.__enter__.return_value = mock_resp
    mock_urlopen.return_value = mock_resp

    with patch.object(settings, "HEARTBEAT_BASE_URL", "https://backend.example.com/"):
        result = send_heartbeat()
        assert result is True

    mock_urlopen.assert_called_once()
    req = mock_urlopen.call_args[0][0]
    assert req.full_url == "https://backend.example.com/api/v1/health"
    assert req.get_method() == "GET"
    with capsys.disabled():
        print(f"\n[success] {req.get_method()} {req.full_url} -> status=200, result={result}")


@patch("src.mdb_sync.utils.heartbeat.urllib.request.urlopen")
def test_send_heartbeat_handles_non_2xx_and_errors(mock_urlopen, capsys):
    mock_resp = MagicMock()
    mock_resp.status = 503
    mock_resp.__enter__.return_value = mock_resp
    mock_urlopen.return_value = mock_resp

    with patch.object(settings, "HEARTBEAT_BASE_URL", "https://backend.example.com"):
        non_2xx_result = send_heartbeat()
        assert non_2xx_result is False

    mock_urlopen.side_effect = urllib.error.URLError("connection refused")
    with patch.object(settings, "HEARTBEAT_BASE_URL", "https://backend.example.com"):
        error_result = send_heartbeat()
        assert error_result is False

    with capsys.disabled():
        print(f"\n[error_handling] status_503={non_2xx_result}, url_error={error_result}")


@patch("src.mdb_sync.utils.heartbeat.send_heartbeat")
def test_wait_with_heartbeat_triggers_only_on_45s_intervals(mock_send_heartbeat, capsys):
    scheduler = SyncScheduler(sync_engine=MagicMock())

    # Simulate monotonic clock advancing by exact wait_chunk on each _stop_event.wait
    now = [100.0]

    def fake_monotonic():
        return now[0]

    def fake_wait(timeout):
        now[0] += timeout
        return False

    with patch("src.mdb_sync.scheduler.sync_scheduler.time.monotonic", side_effect=fake_monotonic), \
         patch.object(scheduler._stop_event, "wait", side_effect=fake_wait), \
         patch.object(settings, "HEARTBEAT_INTERVAL_SECONDS", 45):
        # 150s cooldown -> heartbeats at 45s, 90s, 135s (3 calls), then final 15s wait finishes cooldown
        scheduler._wait_with_heartbeat(150.0)

    assert mock_send_heartbeat.call_count == 3
    with capsys.disabled():
        print(f"\n[45s_intervals] cooldown=150s -> heartbeat_calls={mock_send_heartbeat.call_count}")


@patch("src.mdb_sync.utils.heartbeat.send_heartbeat")
def test_wait_with_heartbeat_stops_immediately_on_stop_event(mock_send_heartbeat, capsys):
    scheduler = SyncScheduler(sync_engine=MagicMock())

    def fake_wait(timeout):
        scheduler._stop_event.set()
        return True

    with patch.object(scheduler._stop_event, "wait", side_effect=fake_wait), \
         patch.object(settings, "HEARTBEAT_INTERVAL_SECONDS", 45):
        scheduler._wait_with_heartbeat(3600.0)

    mock_send_heartbeat.assert_not_called()
    with capsys.disabled():
        print(f"\n[stop_event] stopped immediately -> heartbeat_calls={mock_send_heartbeat.call_count}")


@patch("src.mdb_sync.utils.heartbeat.send_heartbeat")
@patch("src.mdb_sync.utils.mdb_check.verify_mdb_integrity", return_value=True)
@patch("src.mdb_sync.scheduler.sync_scheduler.postgres_breaker.is_available", return_value=True)
def test_scheduler_heartbeat_only_during_cooldown(mock_breaker, mock_mdb, mock_send_heartbeat, capsys):
    scheduler = SyncScheduler(sync_engine=MagicMock())
    scheduler.interval = 100.0

    heartbeat_calls_during_sync = []

    def fake_run_once():
        heartbeat_calls_during_sync.append(mock_send_heartbeat.call_count)

    scheduler.run_once = fake_run_once

    now = [0.0]

    def fake_monotonic():
        return now[0]

    def fake_wait(timeout):
        now[0] += timeout
        return False

    def stop_after_cooldown(*args, **kwargs):
        # Stop after the second heartbeat (at 90s of the 100s cooldown)
        if mock_send_heartbeat.call_count >= 2:
            scheduler._stop_event.set()
        return True

    mock_send_heartbeat.side_effect = stop_after_cooldown

    with patch("src.mdb_sync.scheduler.sync_scheduler.time.monotonic", side_effect=fake_monotonic), \
         patch.object(scheduler._stop_event, "wait", side_effect=fake_wait), \
         patch.object(settings, "HEARTBEAT_INTERVAL_SECONDS", 45):
        scheduler.start()

    # Zero heartbeats had happened before/during run_once
    assert heartbeat_calls_during_sync == [0]
    # Heartbeats fired during cooldown (at 45s and 90s)
    assert mock_send_heartbeat.call_count == 2
    with capsys.disabled():
        print(
            f"\n[cooldown_only] during_sync={heartbeat_calls_during_sync[0]}, "
            f"during_cooldown={mock_send_heartbeat.call_count}"
        )
