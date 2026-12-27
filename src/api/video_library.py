"""Private Video library browsing and watch-time rankings."""

from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta

from django.db.models import Count, F, Max, Q
from django.db.models.functions import Coalesce, NullIf
from django.utils import timezone
from rest_framework.exceptions import NotFound, ValidationError

from app.models import Video, VideoPlay
from app.play_duration import video_play_seconds
from app.services import video_format

OPTIONS = {
    "view": ("overview", "videos", "channels", "history", "channel", "video", "day"),
    "days": ("30", "1", "7", "month", "all"),
    "format": ("all", "regular", "short", "live", "unknown"),
    "filter": ("all", "rewatched", "missing"),
    "sort": ("recent", "longest", "shortest", "plays"),
    "scope": ("watched", "library"),
}


def _date_range(params, view, days):
    today = timezone.localdate()
    try:
        if view == "day":
            start = date.fromisoformat(params["date"])
            stop = start + timedelta(days=1)
        elif days == "month":
            start = date.fromisoformat(params.get("month", today.strftime("%Y-%m")) + "-01")
            stop = (start.replace(day=28) + timedelta(days=4)).replace(day=1)
        elif days == "all" or view == "videos":
            return None
        else:
            start = today - timedelta(days=int(days) - 1)
            stop = today + timedelta(days=1)
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        message = "Invalid library date."
        raise ValidationError(message) from exc
    return start, stop


def _page(rows, limit, offset):
    return {"rows": rows[offset:offset + limit], "more": len(rows) > offset + limit}


def _highlights(watched, selected_format):
    regular = [row for row in watched if row["format"] == "regular"]
    lengths = sorted((row for row in regular if row["length"]), key=lambda row: row["length"])
    highlights = []
    if lengths:
        highlights.append({"label": "Longest regular video", "video": lengths[-1]})
        if len(lengths) > 1:
            highlights.append({"label": "Shortest regular video", "video": lengths[0]})
    for kind, label in (("short", "Most played Short"), ("regular", "Most played regular video")):
        top = max((row for row in watched if row["format"] == kind), key=lambda row: row["plays"], default=None)
        if top and top["plays"] > 1:
            highlights.append({"label": label, "video": top})
    if selected_format != "all" and watched and not lengths:
        top = max(watched, key=lambda row: row["seconds"])
        if top["seconds"]:
            highlights.append({"label": "Most watch time", "video": top})
    return highlights


def video_library(user, params, limit, offset):
    """Return viewer-scoped videos, history and watch-time breakdowns."""
    for key, values in OPTIONS.items():
        if key in params and params[key] not in values:
            message = f"Invalid {key}."
            raise ValidationError(message)
    view = params.get("view", "overview")
    selected_format = params.get("format", "all")
    videos = Video.objects.filter(user=user)
    if selected_format == "live":
        videos = videos.filter(item__video_format__in=(video_format.LIVE, video_format.ARCHIVE))
    elif selected_format != "all":
        videos = videos.filter(item__video_format=video_format.filter_value(selected_format))
    if view == "channel":
        videos = videos.filter(channel=params.get("channel", ""))
    elif view == "video":
        try:
            pk = int(params.get("id", ""))
        except ValueError as exc:
            message = "Invalid video id."
            raise ValidationError(message) from exc
        if not 0 < pk < 2**63:
            raise NotFound
        videos = videos.filter(pk=pk)
    elif view == "videos":
        query = params.get("q", "").strip()
        if query:
            videos = videos.filter(Q(item__title__icontains=query) | Q(channel__icontains=query))
        videos = videos.annotate(
            runtime=Coalesce(NullIf("length_seconds", 0), NullIf("item__video_game_tag__runtime_seconds", 0)),
            play_count=Count("plays"), last_play=Max("plays__end_date"),
        )
        if params.get("filter") == "missing":
            videos = videos.filter(runtime__isnull=True)
        elif params.get("filter") == "rewatched":
            videos = videos.filter(play_count__gt=1)
        order = {
            "plays": "-play_count",
            "longest": F("runtime").desc(nulls_last=True),
            "shortest": F("runtime").asc(nulls_last=True),
        }.get(params.get("sort"), F("last_play").desc(nulls_last=True))
        page = videos.order_by(order, "-pk").values_list(
            "pk", "item__title", "channel", "item__image", "item__video_format", "runtime", "play_count",
        )[offset:offset + limit + 1]
        rows = [
            {"id": pk, "title": title, "channel": channel, "image": image, "format": kind or "unknown",
             "length": runtime or 0, "plays": count}
            for pk, title, channel, image, kind, runtime, count in page
        ]
        return _page(rows, limit, 0)
    plays = VideoPlay.objects.filter(video__in=videos)
    days = params.get("days", "30")
    date_range = _date_range(params, view, days) if view != "videos" else None
    if date_range:
        start, stop = (timezone.make_aware(datetime.combine(day, time.min)) for day in date_range)
        plays = plays.filter(end_date__gte=start, end_date__lt=stop)
    plays = plays.order_by("-end_date", "-pk")
    history_view = view in ("history", "day", "video")
    if history_view:
        plays = plays[offset:offset + limit + 1]
        if view != "video":
            videos = videos.filter(pk__in=plays.values("video_id"))
    library = {}
    evidence = {}
    channel_sizes = Counter()
    if view in ("overview", "channels"):
        channel_sizes = dict(videos.order_by().values("channel").annotate(size=Count("pk")).values_list("channel", "size"))
        videos = videos.filter(pk__in=plays.order_by().values("video_id"))
    for pk, title, channel, image, kind, length, runtime, source, tag_kind in videos.order_by("pk").values_list(
        "pk", "item__title", "channel", "item__image", "item__video_format", "length_seconds",
        "item__video_game_tag__runtime_seconds", "item__source", "item__video_game_tag__content_format",
    ).iterator():
        library[pk] = {
            "id": pk, "title": title, "channel": channel, "image": image, "format": kind or "unknown",
            "length": length or runtime or 0, "plays": 0, "seconds": 0,
        }
        evidence[pk] = source == "youtube", kind or tag_kind
        if view == "channel":
            channel_sizes[channel] += 1
    if view == "video" and not library:
        raise NotFound
    daily = defaultdict(Counter)
    formats = defaultdict(Counter)
    channels = defaultdict(Counter)
    recent = {}
    history = []
    stats = Counter(plays=0, seconds=0, estimated=0, missing=0)
    for pk, video_id, ended, position, observed, estimate, reasons, start, end in plays.values_list(
        "pk", "video_id", "end_date", "progress", "observed_seconds", "estimated_seconds",
        "duration_evidence", "window_start", "window_end",
    ).iterator():
        row = library.get(video_id)
        if row is None:
            continue
        youtube, kind = evidence[video_id]
        seconds = video_play_seconds(
            position, row["length"], observed=observed, estimated=estimate, evidence=reasons,
            youtube=youtube, youtube_format=kind, window_start=start, window_end=end,
        )
        estimated = seconds is not None and observed is None and (youtube or bool(reasons) or not position)
        if history_view:
            history.append({"id": pk, "date": timezone.localtime(ended).isoformat(),
                            "seconds": seconds, "estimated": estimated, "video": row})
            continue
        recent.setdefault(video_id, ended)
        row["plays"] += 1
        row["seconds"] += seconds or 0
        if view == "overview":
            day = daily[timezone.localdate(ended)]
            kind_counts = formats["live" if row["format"] == "archive" else row["format"]]
            for counts in (stats, day, kind_counts):
                counts["plays"] += 1
                counts["seconds"] += seconds or 0
            stats["estimated"] += estimated
            stats["missing"] += seconds is None
        channel = channels[row["channel"]]
        channel["plays"] += 1
        channel["seconds"] += seconds or 0
        channel["watched"] += row["plays"] == 1
    if history_view:
        result = _page(history, limit, 0)
        if view == "video":
            result["video"] = next(iter(library.values()))
        return result
    watched = [library[pk] for pk in recent]
    rankings = [{"channel": name, "library": channel_sizes.get(name, 0), **counts} for name, counts in channels.items()]
    rankings.sort(key=lambda row: (-row["seconds"], -row["plays"], row["channel"].casefold()))
    if view == "channels":
        return _page(rankings, limit, offset)
    if view == "channel":
        rows = list(library.values()) if params.get("scope") == "library" else watched
        result = _page(rows, limit, offset)
        result["summary"] = rankings[0] if rankings else {
            "channel": params.get("channel", ""), "library": len(library), "watched": 0, "seconds": 0, "plays": 0,
        }
        return result
    if date_range:
        first, stop = date_range
        stop = min(stop, timezone.localdate() + timedelta(days=1))
        for delta in range((stop - first).days):
            daily.setdefault(first + timedelta(days=delta), Counter(plays=0, seconds=0))
    stats.update(videos=len(watched), channels=len(channels))
    return {
        "stats": stats, "recent": watched[:8], "channels": rankings[:5],
        "daily": [{"date": day.isoformat(), **counts} for day, counts in sorted(daily.items())],
        "breakdown": [{"format": kind, **counts} for kind, counts in formats.items()],
        "highlights": _highlights(watched, selected_format),
    }
